"""The ``import_keyword_parents`` setting across every path that reads keywords."""

import json

import config as cfg
import pytest
from audit import check_drift
from importer import _import_photo_keywords
from keyword_identity import drop_parent_keywords, path_key
from scanner.keywords import _import_embedded_keywords_for_photo, _import_keywords_for_photo
from services import keyword_tagging, photo_ingest, workspace_folders
from sync import sync_from_xmp
from xmp import read_keyword_lists, write_sidecar

FLAT = {"Birds", "Raptors", "Osprey"}
PATHS = {"Birds|Raptors|Osprey"}


@pytest.fixture
def library(tmp_path, monkeypatch):
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    cfg.save({"import_keyword_parents": False})
    folder = tmp_path / "photos"
    folder.mkdir()
    (folder / "bird.jpg").write_bytes(b"jpeg")
    db = Database(str(tmp_path / "test.db"))
    folder_id = workspace_folders.add_folder(db, str(folder), name="photos")
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename="bird.jpg", extension=".jpg", file_size=4, file_mtime=1.0,
    )
    return db, photo_id, str(folder / "bird.xmp")


def _tags(db, photo_id):
    return {(k["name"], k["parent_id"]) for k in db.photo_keywords.get_for_photo(photo_id)}


def _names(db):
    """Which of the sidecar's keywords the library holds (new libraries start with some genres)."""
    return {row["name"] for row in db.keyword_tree.parent_rows()} & FLAT


def test_scan_imports_only_the_keyword_itself(library):
    db, photo_id, xmp = library
    write_sidecar(xmp, flat_keywords=FLAT, hierarchical_keywords=PATHS)
    assert _import_keywords_for_photo(db, photo_id, xmp) is True
    assert _tags(db, photo_id) == {("Osprey", None)}
    assert _names(db) == {"Osprey"}


def test_default_keeps_the_hierarchy(library):
    db, photo_id, xmp = library
    cfg.save({})
    write_sidecar(xmp, flat_keywords=FLAT, hierarchical_keywords=PATHS)
    _import_keywords_for_photo(db, photo_id, xmp)
    assert _names(db) == {"Birds", "Raptors", "Osprey"}
    assert len(_tags(db, photo_id)) == 3


def test_keyword_listed_in_its_own_right_survives(library):
    db, _, _ = library
    flat, paths = drop_parent_keywords(db, {"Birds", "Raptors", "Osprey"}, ["Birds|Raptors", "Birds|Raptors|Osprey"])
    assert flat == {"Raptors", "Osprey"}
    assert paths == []


def test_path_already_in_the_library_is_followed(library):
    db, photo_id, xmp = library
    state = db.keywords.add("California", kw_type="location")
    place = db.keywords.add("Lake Hodges", parent_id=state, kw_type="location")
    write_sidecar(xmp, flat_keywords={"Lake Hodges"}, hierarchical_keywords={"California|Lake Hodges"})
    _import_keywords_for_photo(db, photo_id, xmp)
    assert {k["id"] for k in db.photo_keywords.get_for_photo(photo_id)} == {place}


def test_path_of_a_merged_keyword_still_finds_it(library):
    db, photo_id, xmp = library
    merged = db.keywords.add("European robin")
    other = db.keywords.add("Robin")
    path = ["Wildlife", "Robin"]
    db.keyword_merges.set_alias(path_key(path), json.dumps(path), merged)
    write_sidecar(xmp, flat_keywords=set(path), hierarchical_keywords={"|".join(path)})
    _import_keywords_for_photo(db, photo_id, xmp)
    assert {k["id"] for k in db.photo_keywords.get_for_photo(photo_id)} == {merged}
    sync_from_xmp(db, [photo_id])
    assert {k["id"] for k in db.photo_keywords.get_for_photo(photo_id)} == {merged}
    rows = {r["name"]: r["id"] for r in db.keyword_tree.parent_rows()}
    assert rows["Robin"] == other
    assert "Wildlife" not in rows


def test_removed_group_does_not_hide_the_keyword_below_it(library):
    db, photo_id, xmp = library
    write_sidecar(xmp, flat_keywords=FLAT, hierarchical_keywords=PATHS)
    db.pending_changes.queue(photo_id, "keyword_remove", "Birds")
    _import_keywords_for_photo(db, photo_id, xmp)
    assert _tags(db, photo_id) == {("Osprey", None)}


def test_embedded_keywords_drop_parents_and_stay_removed(library):
    db, photo_id, _ = library
    meta = {"XMP": {"Subject": sorted(FLAT), "HierarchicalSubject": sorted(PATHS)}}
    assert _import_embedded_keywords_for_photo(db, photo_id, meta) is True
    assert _tags(db, photo_id) == {("Osprey", None)}
    osprey = db.photo_keywords.get_for_photo(photo_id)[0]["id"]
    keyword_tagging.untag_photo(db, photo_id, osprey)
    assert _import_embedded_keywords_for_photo(db, photo_id, meta) is False
    assert _tags(db, photo_id) == set()


def test_embedded_path_removed_before_the_setting_changed_stays_removed(library):
    db, photo_id, _ = library
    cfg.save({})
    meta = {"XMP": {"HierarchicalSubject": sorted(PATHS)}}
    _import_embedded_keywords_for_photo(db, photo_id, meta)
    for row in db.photo_keywords.get_for_photo(photo_id):
        keyword_tagging.untag_photo(db, photo_id, row["id"])
    cfg.save({"import_keyword_parents": False})
    assert _import_embedded_keywords_for_photo(db, photo_id, meta) is False
    assert _tags(db, photo_id) == set()


def test_reading_xmp_back_and_drift_ignore_parents(library):
    db, photo_id, xmp = library
    write_sidecar(xmp, flat_keywords=FLAT, hierarchical_keywords=PATHS)
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add("Osprey"))
    assert check_drift(db) == []
    sync_from_xmp(db, [photo_id])
    assert _tags(db, photo_id) == {("Osprey", None)}
    assert _names(db) == {"Osprey"}


def test_parents_the_photo_already_has_match_the_sidecar(library):
    db, photo_id, xmp = library
    write_sidecar(xmp, flat_keywords=FLAT, hierarchical_keywords=PATHS)
    for name in ("Birds", "Osprey"):
        keyword_tagging.tag_photo(db, photo_id, db.keywords.add(name))
    assert check_drift(db) == []
    sync_from_xmp(db, [photo_id])
    assert _tags(db, photo_id) == {("Birds", None), ("Osprey", None)}


def test_catalog_import_drops_parents_in_library_and_sidecar(library):
    db, photo_id, xmp = library
    _import_photo_keywords(
        db, {"id": photo_id}, {"flat_keywords": FLAT, "hierarchical_keywords": PATHS},
        xmp.replace(".xmp", ".jpg"), True,
    )
    assert _tags(db, photo_id) == {("Osprey", None)}
    assert read_keyword_lists(xmp) == ({"Osprey"}, [])
