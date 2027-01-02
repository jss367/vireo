"""POST /api/keywords/top-level: file keywords outside any parent."""

from services import keyword_tagging


def _post(app, ids):
    return app.test_client().post("/api/keywords/top-level", json={"keyword_ids": ids})


def _parent(db, keyword_id):
    return next(r["parent_id"] for r in db.keyword_tree.parent_rows() if r["id"] == keyword_id)


def test_moves_keywords_and_keeps_their_photos_and_children(app_and_db):
    app, db = app_and_db
    photo = db.photos.list_page()[0]["id"]
    with db.transaction():
        birds = db.keywords.add("Group of birds")
        thrushes = db.keywords.add("My thrushes", parent_id=birds)
        below = db.keywords.add("Garden thrush", parent_id=thrushes)
        keyword_tagging.tag_photo(db, photo, thrushes)
    assert _post(app, [thrushes, birds]).get_json() == {"moved": [thrushes], "blocked": []}
    assert _parent(db, thrushes) is None
    assert _parent(db, below) == thrushes
    assert thrushes in {k["id"] for k in db.photo_keywords.get_for_photo(photo)}


def test_old_path_still_resolves_to_the_moved_keyword(app_and_db):
    from keyword_identity import resolve_import_path

    app, db = app_and_db
    with db.transaction():
        group = db.keywords.add("Group of birds")
        child = db.keywords.add("Garden thrush", parent_id=group)
    _post(app, [child])
    assert resolve_import_path(db.keyword_merges, ["Group of birds", "Garden thrush"]) == child


def test_importing_an_old_path_recreates_nothing(app_and_db):
    from scanner.keywords import _import_keyword_lists

    app, db = app_and_db
    photo = db.photos.list_page()[0]["id"]
    with db.transaction():
        group = db.keywords.add("Group of birds")
        middle = db.keywords.add("My raptors", parent_id=group)
        leaf = db.keywords.add("Fish hawk", parent_id=middle)
    _post(app, [middle])
    with db.transaction():
        db.keyword_tree.delete(group)
    before = {r["id"] for r in db.keyword_tree.parent_rows()}
    with db.transaction():
        _import_keyword_lists(db, photo, {"Fish hawk"}, ["Group of birds|My raptors|Fish hawk"])
    assert {r["id"] for r in db.keyword_tree.parent_rows()} == before
    assert leaf in {k["id"] for k in db.photo_keywords.get_for_photo(photo)}


def test_a_reviewed_alias_on_an_old_path_survives_the_move(app_and_db):
    import json

    from keyword_identity import path_key, resolve_import_path

    app, db = app_and_db
    old = ["Group of birds", "Garden thrush"]
    with db.transaction():
        target = db.keywords.add("Wood thrush of mine")
        nested = db.keywords.add(old[1], parent_id=db.keywords.add(old[0]))
        db.keyword_merges.set_alias(path_key(old), json.dumps(old), target)
    assert _post(app, [nested]).get_json()["moved"] == [nested]
    assert resolve_import_path(db.keyword_merges, old) == target


def test_refuses_a_name_already_used_at_the_top(app_and_db):
    app, db = app_and_db
    with db.transaction():
        top = db.keywords.add("Dyke Marsh")
        first, second = db.keywords.add("Places A"), db.keywords.add("Places B")
        nested = db.keywords.add("dyke marsh", parent_id=first)
        one = db.keywords.add("Pier", parent_id=first)
        two = db.keywords.add("Pier", parent_id=second)
    data = _post(app, [nested, one, two, 999999]).get_json()
    assert data["moved"] == [one]
    assert [b["id"] for b in data["blocked"]] == [nested, two, 999999]
    assert _parent(db, nested) == first
    assert _parent(db, top) is None


def test_moved_location_rewrites_sidecars_below_it(app_and_db):
    app, db = app_and_db
    photo = db.photos.list_page()[0]["id"]
    with db.transaction():
        state = db.keywords.add("Oregon", kw_type="location")
        county = db.keywords.add("Lane County", parent_id=state, kw_type="location")
        park = db.keywords.add("Skinner Butte", parent_id=county, kw_type="location")
        keyword_tagging.tag_photo(db, photo, park)
    _post(app, [county])
    assert db.locations.has_pending_change(photo)


def test_rejects_a_malformed_request(app_and_db):
    app, _ = app_and_db
    for ids in ([], "1", [True], [1.5], None):
        assert _post(app, ids).status_code == 400
