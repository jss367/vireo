"""Exact-value picker predicates and model choices use library semantics."""
import config as cfg
import pytest
from services import keyword_tagging, photo_ingest, workspace_folders


@pytest.fixture(autouse=True)
def isolated_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))


def _photo(db, folder, name, **cols):
    pid = photo_ingest.add_photo(db, folder_id=folder, filename=name, extension=".jpg", file_size=1, file_mtime=1)
    if cols:
        db.conn.execute("UPDATE photos SET " + ", ".join(f"{key}=?" for key in cols) + " WHERE id=?",
                        [*cols.values(), pid])
        db.conn.commit()
    return pid


@pytest.mark.parametrize("field", ["camera_make", "camera_model", "lens"])
def test_equipment_choices_include_any_and_exclude_all(db, tmp_path, field):
    folder = workspace_folders.add_folder(db, str(tmp_path / "photos"))
    a = _photo(db, folder, "a.jpg", **{field: "Alpha"})
    b = _photo(db, folder, "b.jpg", **{field: "Beta"})
    c = _photo(db, folder, "c.jpg")
    def ids(op, value):
        return set(db.collections.query_photo_ids([{"field": field, "op": op, "value": value}]))
    assert ids("in", ["ALPHA", "beta"]) == {a, b}
    assert ids("not_in", ["ALPHA", "beta"]) == {c}
    assert ids("in", []) == set()
    assert ids("not_in", []) == {a, b, c}
    assert ids("contains", "pha") == {a}


@pytest.mark.parametrize("field", ["keyword", "species"])
def test_keyword_choices_match_any_and_exclude_all(db, tmp_path, field):
    folder = workspace_folders.add_folder(db, str(tmp_path / "photos"))
    a = _photo(db, folder, "a.jpg")
    b = _photo(db, folder, "b.jpg")
    c = _photo(db, folder, "c.jpg")
    hawk = db.keywords.add("Hawk", is_species=True)
    robin = db.keywords.add("Robin", is_species=True)
    keyword_tagging.tag_photo(db, a, hawk)
    keyword_tagging.tag_photo(db, a, robin)
    keyword_tagging.tag_photo(db, b, robin)
    db.commit()
    assert set(db.collections.query_photo_ids([{"field": field, "op": "in", "value": ["Hawk", "Robin"]}])) == {a, b}
    assert set(db.collections.query_photo_ids([{"field": field, "op": "not_in", "value": ["Hawk", "Robin"]}])) == {c}
    nested = {"mode": "any", "rules": [
        {"field": field, "op": "in", "value": ["Hawk"]},
        {"field": "filename", "op": "is", "value": "c.jpg"},
    ]}
    assert set(db.collections.query_photo_ids(nested)) == {a, c}


@pytest.mark.parametrize("field", ["keyword", "species"])
def test_name_lists_match_the_same_photos_as_single_names(db, tmp_path, field):
    """Including the case folding, the taxon's root spelling and leaves without a root."""
    folder = workspace_folders.add_folder(db, str(tmp_path / "photos"))
    photos = {name: _photo(db, folder, f"{name}.jpg") for name in ("hawk", "leaf", "rootless", "none")}
    with db.transaction():
        for taxon, name in ((9001, "Auriparus flaviceps"), (9002, "Corvus corax")):
            db.conn.execute("INSERT INTO taxa (id, name, rank) VALUES (?, ?, 'species')", (taxon, name))
        parent = db.keywords.add("Desert birds")
        hawk = db.keywords.add("Hawk", is_species=True)
        verdin = db.keywords.add("Verdin", is_species=True)
        leaf = db.keywords.add("Desert Verdin", parent_id=parent, is_species=True)
        raven = db.keywords.add("Desert Raven", parent_id=parent, is_species=True)
        for taxon, ids in ((9001, (verdin, leaf)), (9002, (raven,))):
            for kid in ids:
                db.conn.execute("UPDATE keywords SET taxon_id=? WHERE id=?", (taxon, kid))
        for name, kid in (("hawk", hawk), ("leaf", leaf), ("rootless", raven)):
            keyword_tagging.tag_photo(db, photos[name], kid)

    def ids(op, value):
        return set(db.collections.query_photo_ids([{"field": field, "op": op, "value": value}]))

    everything = set(photos.values())
    for names in (["HAWK"], ["Verdin"], ["Desert Verdin"], ["desert raven", "Hawk"], ["Absent", None], ["Verdin", "Hawk"]):
        each = set().union(*(ids("is", name) for name in names))
        assert ids("in", names) == each, names
        assert ids("not_in", names) == everything - each, names
    assert ids("in", ["Verdin"] if field == "species" else ["Desert Verdin"]) == {photos["leaf"]}
    assert ids("in", ["Desert Raven"]) == {photos["rootless"]}


@pytest.mark.parametrize("field", ["keyword", "species"])
@pytest.mark.parametrize("op", ["in", "not_in"])
def test_long_name_list_does_not_grow_the_query(db, field, op):
    """A subquery per name took hours on a large library once a list held hundreds."""
    def compiled(count):
        rule = {"field": field, "op": op, "value": [f"Bird {i}" for i in range(count)]}
        return db.library.relation([rule]).sql
    assert compiled(2000) == compiled(2)


def test_model_choices_respect_workspace_and_visible_predictions(db, tmp_path):
    folder = workspace_folders.add_folder(db, str(tmp_path / "photos"))
    a = _photo(db, folder, "a.jpg")
    def predict(pid, model, confidence=0.95, status="pending"):
        det = db.detections.save(pid, [{"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": confidence}], detector_model=model)[0]
        db.predictions.add(det, species="Hawk", confidence=0.9, model=model, status=status)
        db.commit()
    predict(a, "Visible model")
    predict(a, "Hidden detector", confidence=0.01)
    predict(a, "Alternative only", status="alternative")
    db.commit()
    folder2 = workspace_folders.add_folder(db, str(tmp_path / "elsewhere"), link_to_workspace=False)
    predict(_photo(db, folder2, "elsewhere.jpg"), "Other workspace model")
    assert db.collections.get_filter_field_values("classifier_model") == [{"value": "Visible model", "count": 1}]
    assert db.collections.get_filter_field_values("classifier_model", q="Visible") == [{"value": "Visible model", "count": 1}]
    assert db.collections.get_filter_field_values("classifier_model", q="%") == []
    assert db.collections.get_filter_field_values("classifier_model", rules=[{"field": "filename", "op": "is", "value": "missing"}]) == []
