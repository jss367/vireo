"""One list of highlights per species, ordered by recorded comparisons.

A highlight is catalog-wide, and its number in a species row is its place
among the highlights that row can show. Adding, moving and removing one each
record a comparison, scoped to what the page showed, so a trip's order never
claims anything about another trip.
"""

import json
import sqlite3

import pytest
from canonical_schema import create_species_choices
from highlights_payload import HighlightsQuery, build_highlights_payload
from schema import _merge_species_highlights
from services import keyword_tagging
from wait import wait_for_job_via_runner


def _folder(db, path):
    fid = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')",
        (path, path.strip("/")),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db._ws_id(), fid),
    )
    return fid


def _photo(db, fid, name, timestamp, quality):
    pid = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, timestamp, quality_score, flag) "
        "VALUES (?, ?, ?, ?, 'none')",
        (fid, name, timestamp, quality),
    ).lastrowid
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Bald Eagle", is_species=True))
    return pid


@pytest.fixture
def trips(app_and_db):
    """Two trips with eagles; Vireo's score prefers the later photo of each."""
    app, db = app_and_db
    first = _folder(db, "/trip-2024")
    second = _folder(db, "/trip-2025")
    photos = {
        "a1": _photo(db, first, "a1.jpg", "2024-05-01T08:00:00", 0.4),
        "a2": _photo(db, first, "a2.jpg", "2024-05-01T08:01:00", 0.6),
        "a3": _photo(db, first, "a3.jpg", "2024-05-01T08:02:00", 0.9),
        "b1": _photo(db, second, "b1.jpg", "2025-05-01T08:00:00", 0.3),
        "b2": _photo(db, second, "b2.jpg", "2025-05-01T08:01:00", 0.8),
    }
    db.commit()
    return app, db, {"first": first, "second": second}, photos


def _add(client, photo_id, **scope):
    return client.post(
        "/api/species-highlights",
        json={"species": "Bald Eagle", "photo_id": photo_id, **scope},
    )


def _move(client, photo_id, direction, **extra):
    return client.patch(
        "/api/species-highlights/order",
        json={"species": "Bald Eagle", "photo_id": photo_id, "direction": direction, **extra},
    )


def _settle_jobs(app):
    """Wait until background jobs started by earlier requests are persisted.

    Adding a highlight starts a suggested-edits job that writes the catalog
    (its ``job_history`` row) on its own thread. A catalog snapshot taken
    while it runs would race those writes.
    """
    runner = app._job_runner
    for job in runner.list_jobs():
        wait_for_job_via_runner(runner, job["id"], wait_for_history=True)


def _row(db, folder_id=None):
    """The eagle row as the Highlights page gets it for a folder or everything."""
    payload = build_highlights_payload(db, HighlightsQuery(
        scope="workspace" if folder_id is None else "folder",
        folder_id=folder_id, min_quality=0.0,
    ))
    return next(b for b in payload["buckets"] if b["species"] == "Bald Eagle")


def _highlights(bucket):
    return [(p["id"], p["highlight_rank"]) for p in bucket["photos"] if p["is_highlighted"]]


def test_a_new_highlight_takes_the_next_number_in_the_folder_it_was_added_in(trips):
    app, db, folders, photos = trips
    client = app.test_client()

    first = _add(client, photos["a1"], folder_id=folders["first"]).get_json()
    second = _add(client, photos["a2"], folder_id=folders["first"]).get_json()

    assert first["added"] is True and first["after"] == []
    assert second["added"] is True and second["after"] == [photos["a1"]]
    bucket = _row(db, folders["first"])
    assert _highlights(bucket) == [(photos["a1"], 1), (photos["a2"], 2)]
    # Highlights lead the row even though Vireo scores a3 highest.
    assert [p["id"] for p in bucket["photos"]][:3] == [
        photos["a1"], photos["a2"], photos["a3"],
    ]
    assert bucket["highlight_count"] == 2
    assert bucket["best_decision"]["kind"] == "highlight"
    assert bucket["best_decision"]["photo_id"] == photos["a1"]


def test_adding_a_highlight_twice_changes_nothing(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])
    _add(client, photos["a2"], folder_id=folders["first"])

    again = _add(client, photos["a1"], folder_id=folders["first"]).get_json()

    assert again["added"] is False
    assert _highlights(_row(db, folders["first"])) == [
        (photos["a1"], 1), (photos["a2"], 2),
    ]


def test_highlights_of_two_trips_are_numbered_per_trip_and_tie_across_them(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])
    _add(client, photos["a2"], folder_id=folders["first"])

    added = _add(client, photos["b1"], folder_id=folders["second"]).get_json()

    # Added in the second trip, it claims nothing about the first trip's.
    assert added["after"] == []
    assert _highlights(_row(db, folders["second"])) == [(photos["b1"], 1)]
    assert _row(db, folders["second"])["best_decision"]["kind"] == "highlight"
    everything = _row(db)
    decision = everything["best_decision"]
    assert decision["kind"] == "tie"
    assert set(decision["tied_photo_ids"]) == {photos["a1"], photos["b1"]}
    # The newest highlight leads meanwhile; a1 stays ahead of a2.
    assert _highlights(everything) == [
        (photos["b1"], 1), (photos["a1"], 2), (photos["a2"], 3),
    ]


def test_up_on_the_first_highlight_settles_a_tie_in_its_favor(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])
    _add(client, photos["b1"], folder_id=folders["second"])
    assert _row(db)["best_decision"]["kind"] == "tie"

    moved = _move(client, photos["b1"], "up").get_json()

    assert moved["moved"] is True and moved["over"] == [photos["a1"]]
    everything = _row(db)
    assert everything["best_decision"]["kind"] == "highlight"
    assert _highlights(everything) == [(photos["b1"], 1), (photos["a1"], 2)]


def test_up_swaps_a_highlight_with_the_neighbor_the_page_showed(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    for key in ("a1", "a2", "a3"):
        _add(client, photos[key], folder_id=folders["first"])

    moved = _move(
        client, photos["a3"], "up",
        neighbor_id=photos["a2"], folder_id=folders["first"],
    ).get_json()

    assert moved["moved"] is True and moved["over"] == [photos["a2"]]
    # The older "a2 ahead of a3" is the comparison the move replaced.
    assert moved["superseded"] == [
        {"better_photo_id": photos["a2"], "worse_photo_id": photos["a3"]},
    ]
    assert _row(db, folders["first"])["best_decision"]["kind"] == "highlight"
    assert _highlights(_row(db, folders["first"])) == [
        (photos["a1"], 1), (photos["a3"], 2), (photos["a2"], 3),
    ]


def test_down_moves_a_highlight_behind_the_next_one(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    for key in ("a1", "a2", "a3"):
        _add(client, photos[key], folder_id=folders["first"])

    moved = _move(client, photos["a1"], "down", folder_id=folders["first"]).get_json()

    assert moved["moved"] is True and moved["after"] == [photos["a2"]]
    assert _highlights(_row(db, folders["first"])) == [
        (photos["a2"], 1), (photos["a1"], 2), (photos["a3"], 3),
    ]


def test_down_on_the_last_highlight_changes_nothing(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])
    _add(client, photos["a2"], folder_id=folders["first"])

    moved = _move(client, photos["a2"], "down", folder_id=folders["first"]).get_json()

    assert moved["moved"] is False
    assert db.conn.execute("SELECT COUNT(*) FROM species_choices").fetchone()[0] == 2


def test_moving_a_photo_that_is_not_a_highlight_is_refused(trips):
    app, _db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])

    response = _move(client, photos["a2"], "up", folder_id=folders["first"])

    assert response.status_code == 404


def test_a_neighbor_that_is_not_a_highlight_is_refused(trips):
    app, _db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])

    response = _move(
        client, photos["a1"], "down",
        neighbor_id=photos["a2"], folder_id=folders["first"],
    )

    assert response.status_code == 400


@pytest.fixture(params=["folder", "collection", "rules", "species"])
def scoped_highlights(trips, request):
    app, db, folders, photos = trips
    client = app.test_client()
    for key in ("a1", "a2", "b1"):
        folder = folders["second" if key == "b1" else "first"]
        assert _add(client, photos[key], folder_id=folder).status_code == 200
    rules = [{"field": "photo_ids", "value": [photos["a1"], photos["a2"]]}]
    if request.param == "folder":
        scope = {"folder_id": folders["first"]}
    elif request.param == "collection":
        collection = db.collections.add("Synthetic trip", json.dumps(rules))
        db.commit()
        scope = {"collection_id": collection}
    elif request.param == "species":
        kid = db.keywords.add("Second bird", is_species=True)
        for key in ("a1", "a2"):
            keyword_tagging.tag_photo(db, photos[key], kid)
        db.commit()
        scope = {"rules": [{"field": "species_branch", "op": "exact", "value": f"keyword:{kid}",
                            "workspace_id": db.catalog_key}]}
    else:
        scope = {"rules": rules}
    return client, db, folders, photos, scope


@pytest.mark.parametrize("direction", ["up", "down"])
def test_neighbor_outside_requested_scope_is_refused_without_changes(scoped_highlights, direction):
    client, db, folders, photos, scope = scoped_highlights
    before = db.species_choices.comparisons("Bald Eagle")
    before_orders = [_highlights(_row(db, folder)) for folder in folders.values()]

    response = _move(
        client, photos["a1"], direction, neighbor_id=photos["b1"], **scope,
    )

    assert response.status_code == 400
    assert db.species_choices.comparisons("Bald Eagle") == before
    assert [_highlights(_row(db, folder)) for folder in folders.values()] == before_orders


@pytest.mark.parametrize("direction", ["up", "down"])
def test_neighbor_inside_requested_scope_can_change_order(scoped_highlights, direction):
    client, db, folders, photos, scope = scoped_highlights
    moving, neighbor = (photos["a2"], photos["a1"])
    if direction == "down":
        moving, neighbor = neighbor, moving

    response = _move(client, moving, direction, neighbor_id=neighbor, **scope)

    assert response.status_code == 200
    assert response.get_json()["moved"] is True
    assert _highlights(_row(db, folders["first"])) == [
        (photos["a2"], 1), (photos["a1"], 2),
    ]
    assert _highlights(_row(db, folders["second"])) == [(photos["b1"], 1)]


@pytest.mark.parametrize("already_highlighted", [False, True])
def test_addition_outside_requested_scope_is_refused_without_changes(scoped_highlights, already_highlighted):
    client, db, _folders, photos, scope = scoped_highlights
    target = photos["b1"] if already_highlighted else photos["b2"]
    _settle_jobs(client.application)
    before = list(db.conn.iterdump())

    response = _add(client, target, **scope)

    assert response.status_code == 400
    assert list(db.conn.iterdump()) == before


def test_addition_inside_requested_scope_takes_next_place(scoped_highlights):
    client, db, folders, photos, scope = scoped_highlights
    client.delete("/api/species-highlights", json={
        "species": "Bald Eagle", "photo_id": photos["a2"],
    })

    response = _add(client, photos["a2"], **scope)

    assert response.status_code == 200
    assert response.get_json()["added"] is True
    assert response.get_json()["after"] == [photos["a1"]]
    assert _highlights(_row(db, folders["first"])) == [
        (photos["a1"], 1), (photos["a2"], 2),
    ]


@pytest.mark.parametrize("edge_kind", ["losers", "winners"])
def test_removal_neither_bridges_nor_deletes_other_species_choices(trips, edge_kind):
    app, db, folders, photos = trips
    first, middle, last = [photos[key] for key in ("a1", "a2", "a3")]
    for pid in (first, middle, last):
        db.set_species_representative("Bald Eagle", pid)
        db.set_species_representative("Golden Eagle", pid)
    owned = db.species_choices.record("Bald Eagle", middle)
    if edge_kind == "losers":
        db.species_choices.record("Golden Eagle", first, [middle])
        db.species_choices.record("Golden Eagle", middle, [last])
    else:
        db.species_choices.record("Golden Eagle", middle, winner_ids=[first])
        db.species_choices.record("Golden Eagle", last, winner_ids=[middle])
    # This other-species edge is inapplicable to Bald Eagle's highlights.
    db.set_species_representative("Golden Eagle", photos["b1"])
    db.species_choices.record("Golden Eagle", middle, [photos["b1"]])
    before = db.species_choices.comparisons("Golden Eagle")
    foreign_choices = [tuple(row) for row in db.conn.execute(
        "SELECT * FROM species_choices WHERE species = 'Golden Eagle' ORDER BY id",
    )]
    db.commit()
    assert _highlights(_row(db, folders["first"])) == [(last, 1), (middle, 2), (first, 3)]

    response = app.test_client().delete("/api/species-highlights", json={
        "species": "Bald Eagle", "photo_id": middle,
    })

    assert response.status_code == 200
    assert _highlights(_row(db, folders["first"])) == [(last, 1), (first, 2)]
    assert _row(db, folders["first"])["best_decision"]["kind"] == "tie"
    assert db.species_choices.comparisons("Golden Eagle") == before
    assert db.species_choices.comparisons("Bald Eagle") == []
    assert [tuple(row) for row in db.conn.execute(
        "SELECT * FROM species_choices WHERE species = 'Golden Eagle' ORDER BY id",
    )] == foreign_choices
    assert db.conn.execute("SELECT id FROM species_choices WHERE id = ?", (owned,)).fetchone() is None


def test_stale_removal_after_relabel_keeps_the_new_species_order(trips):
    from services.species_choices import ranked_in_scope

    app, db, folders, photos = trips
    client = app.test_client()
    ids = [photos[key] for key in ("a1", "a2", "a3")]
    for pid in ids:
        _add(client, pid, folder_id=folders["first"])
    for pid in ids:
        keyword_tagging.untag_photo(db, pid, db.keywords.add("Bald Eagle", is_species=True))
        keyword_tagging.tag_photo(db, pid, db.keywords.add("Golden Eagle", is_species=True))
    db.species_curation.rename_representatives("Bald Eagle", "Golden Eagle")
    db.commit()
    assert ranked_in_scope(db, "Golden Eagle") == ids
    _settle_jobs(app)
    before = list(db.conn.iterdump())

    response = client.delete("/api/species-highlights", json={
        "species": "Bald Eagle", "photo_id": ids[1],
    })

    assert response.status_code == 200
    assert response.get_json()["removed"] == 0
    assert list(db.conn.iterdump()) == before
    assert ranked_in_scope(db, "Golden Eagle") == ids


@pytest.mark.parametrize("ineligible_reason", ["rejected", "retagged", "unavailable", "eligible"])
def test_photo_detail_rank_matches_eligible_highlights(trips, ineligible_reason):
    app, db, folders, photos = trips
    client = app.test_client()
    for key in ("a1", "a2"):
        assert _add(client, photos[key], folder_id=folders["first"]).status_code == 200
    if ineligible_reason == "rejected":
        db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (photos["a1"],))
    elif ineligible_reason == "retagged":
        keyword_tagging.untag_photo(db, photos["a1"], db.keywords.add("Bald Eagle", is_species=True))
    elif ineligible_reason == "unavailable":
        db.conn.execute("UPDATE photos SET folder_id = ? WHERE id = ?", (folders["second"], photos["a1"]))
        db.conn.execute("UPDATE folders SET status = 'offline' WHERE id = ?", (folders["second"],))
    db.commit()
    expected_rank = 2 if ineligible_reason == "eligible" else 1
    assert dict(_highlights(_row(db)))[photos["a2"]] == expected_rank

    response = client.get(f"/api/photos/{photos['a2']}")

    assert response.status_code == 200
    entry = next(e for e in response.get_json()["highlight_list"] if e["species"] == "Bald Eagle")
    assert entry["is_highlighted"] is True
    assert entry["highlight_rank"] == expected_rank


def test_photo_detail_rank_keeps_chains_outside_the_workspace(trips):
    app, db, folders, photos = trips
    first, middle, last = [photos[key] for key in ("a1", "b1", "a3")]
    for pid in (first, middle, last):
        db.set_species_representative("Bald Eagle", pid)
    db.species_choices.record("Bald Eagle", first, [middle])
    db.species_choices.record("Bald Eagle", middle, [last])
    db.conn.execute("DELETE FROM workspace_folders WHERE workspace_id = ? AND folder_id = ?",
                    (db._ws_id(), folders["second"]))
    db.commit()
    assert _highlights(_row(db)) == [(first, 1), (last, 2)]

    response = app.test_client().get(f"/api/photos/{last}")

    assert response.status_code == 200
    entry = next(e for e in response.get_json()["highlight_list"] if e["species"] == "Bald Eagle")
    assert entry["highlight_rank"] == 2


@pytest.mark.parametrize("ineligible", [None, "prediction_review", "detector_floor", "photo_flag", "folder"])
def test_prediction_only_highlight_via_photo_grant_can_carry_order(trips, ineligible):
    from services.species_choices import PhotoScope, ranked_in_scope
    from test_highlights_multi_species import _pred, _subjects

    app, db, folders, photos = trips
    workspace = db.catalog_key
    db.catalog_settings.update(workspace, config_overrides={"detector_confidence": .4})
    first, middle, last = [photos[key] for key in ("a1", "b1", "a3")]
    keyword_tagging.untag_photo(db, middle, db.keywords.add("Bald Eagle", is_species=True))
    detection = _subjects(db, middle, count=1)[0]
    db.conn.execute("UPDATE detections SET detector_confidence = .6 WHERE id = ?", (detection,))
    prediction = _pred(db, detection, "Bald Eagle", .9)
    for pid in (first, middle, last):
        db.set_species_representative("Bald Eagle", pid)
    db.species_choices.record("Bald Eagle", first, [middle])
    db.species_choices.record("Bald Eagle", middle, [last])
    db.photo_visibility.grant(workspace, [middle])
    db.conn.execute("DELETE FROM workspace_folders WHERE workspace_id = ? AND folder_id = ?",
                    (workspace, folders["second"]))
    if ineligible == "prediction_review":
        db.predictions.set_review_status(prediction, workspace, "rejected")
    elif ineligible == "detector_floor":
        db.conn.execute("UPDATE catalog_settings SET config_overrides = ? WHERE id = ?",
                        (json.dumps({"detector_confidence": .8}), workspace))
    elif ineligible == "photo_flag":
        db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (middle,))
    elif ineligible == "folder":
        db.conn.execute("UPDATE folders SET status = 'offline' WHERE id = ?", (folders["second"],))
    db.commit()
    eligible = ineligible is None
    assert (middle in db.species_curation.get_highlights("Bald Eagle", eligible_only=True).get("Bald Eagle", [])) == eligible

    globally_chosen = db.species_curation.get_globally_eligible_representatives("Bald Eagle")

    assert (middle in globally_chosen.get("Bald Eagle", [])) == eligible
    expected = [first, last] if eligible else [last, first]
    assert ranked_in_scope(db, "Bald Eagle", PhotoScope(folder_id=folders["first"])) == expected
    bucket = _row(db, folders["first"])
    assert [pid for pid, _rank in _highlights(bucket)] == expected
    assert bucket["best_decision"]["kind"] == ("highlight" if eligible else "tie")
    response = app.test_client().get(f"/api/photos/{last}")
    entry = next(e for e in response.get_json()["highlight_list"] if e["species"] == "Bald Eagle")
    assert entry["highlight_rank"] == (3 if eligible else 1)
    # The Library card shows only confirmed photos but still chains through
    # the prediction-only highlight, so it agrees with the order above.
    view = {"view": {"version": 1, "catalog": db.library.catalog(), "source": {"kind": "library"}}}
    resolved = app.test_client().post("/api/library/resolve", json={**view, "tool": "highlights"})
    assert resolved.status_code == 200, resolved.json
    card = next(g for g in resolved.json["groups"] if g["id"] in (first, last))
    assert card["id"] == expected[0]
    assert card["tied"] is not eligible
    assert db.species_curation.get_globally_eligible_representatives("Bald Eagle") == globally_chosen


def test_removing_the_middle_highlight_keeps_the_others_in_order(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    for key in ("a1", "a2", "a3"):
        _add(client, photos[key], folder_id=folders["first"])

    removed = client.delete(
        "/api/species-highlights",
        json={"species": "Bald Eagle", "photo_id": photos["a2"]},
    ).get_json()

    assert removed["removed"] == 1
    bucket = _row(db, folders["first"])
    assert _highlights(bucket) == [(photos["a1"], 1), (photos["a3"], 2)]
    # Not a tie: a1 stayed ahead of a3 through the removed photo.
    assert bucket["best_decision"]["kind"] == "highlight"


def test_a_removed_highlight_returns_at_the_end_not_at_its_old_place(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    for key in ("a1", "a2"):
        _add(client, photos[key], folder_id=folders["first"])
    client.delete(
        "/api/species-highlights",
        json={"species": "Bald Eagle", "photo_id": photos["a1"]},
    )

    _add(client, photos["a1"], folder_id=folders["first"])

    assert _highlights(_row(db, folders["first"])) == [
        (photos["a2"], 1), (photos["a1"], 2),
    ]


def test_make_top_highlight_puts_a_photo_first_among_the_folders_highlights(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])
    _add(client, photos["a2"], folder_id=folders["first"])
    _add(client, photos["b1"], folder_id=folders["second"])

    response = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
        "photo_id": photos["a3"], "folder_id": folders["first"],
    })

    assert response.status_code == 200
    assert set(response.get_json()["over"]) == {photos["a1"], photos["a2"]}
    assert _highlights(_row(db, folders["first"])) == [
        (photos["a3"], 1), (photos["a1"], 2), (photos["a2"], 3),
    ]
    # It was never compared with the other trip's highlight.
    assert _row(db)["best_decision"]["kind"] == "tie"


def test_a_hand_reorder_keeps_the_reason_an_earlier_choice_gave(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    client.post("/api/species-best/choose", json={
        "species": "Bald Eagle", "photo_id": photos["a1"],
        "folder_id": folders["first"], "source": "claude", "reason": "eye is sharp",
    })

    _add(client, photos["a2"], folder_id=folders["first"])
    _move(client, photos["a1"], "up", folder_id=folders["first"])

    decision = _row(db, folders["first"])["best_decision"]
    assert decision["kind"] == "highlight"
    assert decision["source"] == "claude"
    assert decision["reason"] == "eye is sharp"


def test_an_added_highlight_records_who_added_it_and_why(trips):
    app, db, folders, photos = trips
    client = app.test_client()

    client.post("/api/species-highlights", json={
        "species": "Bald Eagle", "photo_id": photos["a1"],
        "folder_id": folders["first"], "source": "claude", "reason": "shows the wings",
    })

    decision = _row(db, folders["first"])["best_decision"]
    assert decision["source"] == "claude"
    assert decision["reason"] == "shows the wings"


def test_the_highlight_filter_keeps_species_with_or_without_one(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _add(client, photos["a1"], folder_id=folders["first"])

    def species(selection):
        payload = build_highlights_payload(db, HighlightsQuery(
            scope="workspace", min_quality=0.0, highlight_filter=selection,
        ))
        return [b["species"] for b in payload["buckets"]]

    assert species("yes") == ["Bald Eagle"]
    assert species("no") == []


@pytest.mark.parametrize("extra, status", [
    ({"folder_id": "everywhere"}, 400),
    ({"source": "x" * 200}, 400),
    ({"photo_id": 999999}, 404),
])
def test_a_highlight_write_with_a_bad_request_is_refused_and_writes_nothing(
    trips, extra, status,
):
    app, db, folders, photos = trips
    client = app.test_client()
    body = {"species": "Bald Eagle", "photo_id": photos["a1"], **extra}

    responses = [
        client.post("/api/species-highlights", json=body),
        client.patch("/api/species-highlights/order", json={**body, "direction": "up"}),
        client.post("/api/photo-preferences", json={**body, "purpose": "species_representative"}),
        client.post("/api/photo-preferences", json={**body, "purpose": "highlights"}),
    ]

    assert [r.status_code for r in responses] == [status] * 4
    assert db.species_curation.get_highlights() == {}
    assert db.conn.execute("SELECT COUNT(*) FROM species_choices").fetchone()[0] == 0


def _legacy_catalog():
    """A scratch catalog shaped like one before the merge."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """CREATE TABLE photos (id INTEGER PRIMARY KEY);
           CREATE TABLE species_representatives (
               id INTEGER PRIMARY KEY AUTOINCREMENT, species TEXT NOT NULL,
               photo_id INTEGER NOT NULL, selected_order INTEGER NOT NULL,
               created_at TEXT DEFAULT (datetime('now')),
               updated_at TEXT DEFAULT (datetime('now')),
               UNIQUE(species, photo_id));
           CREATE TABLE species_highlights (
               workspace_id INTEGER NOT NULL, species TEXT NOT NULL,
               photo_id INTEGER NOT NULL, rank INTEGER NOT NULL,
               created_at TEXT DEFAULT (datetime('now')),
               updated_at TEXT DEFAULT (datetime('now')),
               PRIMARY KEY (workspace_id, species, photo_id));"""
    )
    create_species_choices(conn)
    return conn


def _migrated_order(conn, species):
    """The species' highlights after the merge, best first."""
    from repositories.species_choices import SpeciesChoiceRepository
    from species_preference import rank_contenders

    newest_first = [row[0] for row in conn.execute(
        "SELECT photo_id FROM species_representatives WHERE species = ? "
        "ORDER BY selected_order DESC, id DESC", (species,),
    )]
    comparisons = SpeciesChoiceRepository(conn).comparisons(species)
    return rank_contenders(newest_first, comparisons, newest_first)


def test_the_merge_turns_a_ranked_list_into_highlights_in_the_same_order():
    conn = _legacy_catalog()
    conn.executemany(
        "INSERT INTO species_highlights (workspace_id, species, photo_id, rank) "
        "VALUES (1, 'Verdin', ?, ?)",
        [(10, 1), (11, 2), (12, 3)],
    )

    _merge_species_highlights(conn)

    ranking = _migrated_order(conn, "Verdin")
    assert ranking.order == (10, 11, 12)
    assert not ranking.tied
    assert conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name = 'species_highlights'"
    ).fetchone() is None


def test_the_merge_keeps_a_representative_ahead_of_highlights_that_were_not():
    conn = _legacy_catalog()
    conn.execute(
        "INSERT INTO species_representatives (species, photo_id, selected_order) "
        "VALUES ('Verdin', 12, 1)"
    )
    conn.executemany(
        "INSERT INTO species_highlights (workspace_id, species, photo_id, rank) "
        "VALUES (1, 'Verdin', ?, ?)",
        [(10, 1), (11, 2), (12, 3)],
    )

    _merge_species_highlights(conn)

    # The page led with the representative, then the ranked highlights.
    ranking = _migrated_order(conn, "Verdin")
    assert ranking.order == (12, 10, 11)
    assert not ranking.tied


def test_the_merge_leaves_representatives_nobody_ranked_tied():
    conn = _legacy_catalog()
    conn.executemany(
        "INSERT INTO species_representatives (species, photo_id, selected_order) "
        "VALUES ('Verdin', ?, ?)",
        [(10, 1), (11, 2), (12, 3)],
    )
    conn.executemany(
        "INSERT INTO species_highlights (workspace_id, species, photo_id, rank) "
        "VALUES (1, 'Verdin', ?, ?)",
        [(10, 1), (12, 2)],
    )

    _merge_species_highlights(conn)

    ranking = _migrated_order(conn, "Verdin")
    # 10 was ranked ahead of 12; 11 was never compared with either.
    assert ranking.order == (11, 10, 12)
    assert set(ranking.leaders) == {10, 11}


def test_the_merge_is_a_no_op_on_a_catalog_without_the_old_table():
    conn = _legacy_catalog()
    conn.execute("DROP TABLE species_highlights")

    _merge_species_highlights(conn)

    assert conn.execute("SELECT COUNT(*) FROM species_choices").fetchone()[0] == 0


def test_the_merge_keeps_an_existing_choice_between_two_representatives():
    conn = _legacy_catalog()
    # Both 10 and 11 are already representatives, with 10 chosen over 11.
    conn.executemany(
        "INSERT INTO species_representatives (species, photo_id, selected_order) "
        "VALUES ('Verdin', ?, ?)",
        [(10, 1), (11, 2)],
    )
    choice_id = conn.execute(
        "INSERT INTO species_choices (species, photo_id) VALUES ('Verdin', 10)"
    ).lastrowid
    conn.execute(
        "INSERT INTO species_choice_losers (choice_id, photo_id) VALUES (?, 11)",
        (choice_id,),
    )
    # A legacy workspace ranked them the other way around.
    conn.executemany(
        "INSERT INTO species_highlights (workspace_id, species, photo_id, rank) "
        "VALUES (1, 'Verdin', ?, ?)",
        [(11, 1), (10, 2)],
    )

    _merge_species_highlights(conn)

    ranking = _migrated_order(conn, "Verdin")
    assert ranking.order[0] == 10
    assert not ranking.tied


def test_the_merge_keeps_a_transitive_rep_chain_against_a_reversed_legacy_rank():
    conn = _legacy_catalog()
    # Reps 10, 11, 12 with recorded chain 10 > 11 and 11 > 12.
    conn.executemany(
        "INSERT INTO species_representatives (species, photo_id, selected_order) "
        "VALUES ('Verdin', ?, ?)",
        [(10, 1), (11, 2), (12, 3)],
    )
    for better, worse in [(10, 11), (11, 12)]:
        cid = conn.execute(
            "INSERT INTO species_choices (species, photo_id) VALUES ('Verdin', ?)",
            (better,),
        ).lastrowid
        conn.execute(
            "INSERT INTO species_choice_losers (choice_id, photo_id) VALUES (?, ?)",
            (cid, worse),
        )
    # A legacy workspace ranked 12 ahead of 10, reversing the chain.
    conn.executemany(
        "INSERT INTO species_highlights (workspace_id, species, photo_id, rank) "
        "VALUES (1, 'Verdin', ?, ?)",
        [(12, 1), (10, 2)],
    )

    _merge_species_highlights(conn)

    ranking = _migrated_order(conn, "Verdin")
    # The chain 10 > 11 > 12 must still beat the ranked list's 12 > 10.
    assert ranking.order[0] == 10
    assert ranking.order[-1] == 12


@pytest.mark.parametrize("side", ["winners", "losers"])
def test_relabel_carries_only_comparisons_between_moving_highlights_and_undo_restores_them(trips, side):
    from services.edit_history import redo_last_undo, undo_last_edit

    app, db, _folders, photos = trips
    first, second, staying = [photos[key] for key in ("a1", "a2", "a3")]
    source, target = "Bald Eagle", "Golden Eagle"
    with db.transaction():
        for pid in (first, second, staying):
            db.set_species_representative(source, pid)
        keyword_tagging.tag_photo(db, staying, db.keywords.add(target, is_species=True))
        db.set_species_representative(target, staying)
        if side == "winners":
            db.species_choices.record(source, second, winner_ids=[first, staying], reason="portrait")
        else:
            db.species_choices.record(source, first, [second, staying], reason="portrait")
    before = db.species_choices.comparisons(source)

    response = app.test_client().post("/api/highlights/relabel", json={
        "photo_ids": [first, second], "species": target, "from_species": source,
    })
    assert response.status_code == 200
    after = db.species_choices.comparisons(target)
    assert [(c.better, c.worse) for c in after] == [(first, second)]
    assert db.species_choices.comparisons(source) == []
    assert undo_last_edit(db)
    assert db.species_choices.comparisons(source) == before
    assert db.species_choices.comparisons(target) == []
    assert redo_last_undo(db)
    assert db.species_choices.comparisons(target) == after
    assert db.species_choices.comparisons(source) == []


def test_relabel_onto_existing_highlights_keeps_both_orders_for_undo(trips):
    from services.edit_history import undo_last_edit
    from services.species_choices import add_highlight, ranked_in_scope

    app, db, _folders, photos = trips
    first, second = photos["a1"], photos["a2"]
    source, target = "Bald Eagle", "Golden Eagle"
    with db.transaction():
        for pid in (first, second):
            keyword_tagging.tag_photo(db, pid, db.keywords.add(target, is_species=True))
        for pid in (second, first):
            add_highlight(db, target, pid)
        for pid in (first, second):
            add_highlight(db, source, pid)

    response = app.test_client().post("/api/highlights/relabel", json={
        "photo_ids": [first, second], "species": target, "from_species": source,
    })
    assert response.status_code == 200
    assert ranked_in_scope(db, target) == [second, first]
    assert undo_last_edit(db)
    assert ranked_in_scope(db, source) == [first, second]
    assert ranked_in_scope(db, target) == [second, first]


def _highlight_rows(db):
    return {
        table: [tuple(row) for row in db.conn.execute(f"SELECT * FROM {table} ORDER BY 1,2")]
        for table in (
            "species_representatives", "photo_preferences", "species_choices",
            "species_choice_losers", "species_choice_winners",
        )
    }


def test_highlight_history_round_trips_the_order_and_comparison_graph(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    species = {"species": "Bald Eagle"}
    best = {**species, "purpose": "species_representative"}
    first = {"folder_id": folders["first"]}
    actions = [
        lambda: _add(client, photos["a1"], **first),
        lambda: _add(client, photos["a2"], **first),
        lambda: _add(client, photos["b1"], folder_id=folders["second"]),
        lambda: client.post("/api/photo-preferences", json={
            **species, "purpose": "highlights", "photo_id": photos["a3"], **first,
        }),
        lambda: _move(client, photos["a2"], "up", **first),
        lambda: client.post("/api/photo-preferences", json={
            **best, "photo_id": photos["a3"], "year": 2024, "reason": "Sharpest eye", "source": "review",
        }),
        lambda: client.post("/api/species-best/choose", json={
            **species, "photo_id": photos["a1"], "over": [photos["a3"], photos["b1"]],
        }),
        lambda: client.delete("/api/species-highlights", json={**species, "photo_id": photos["a3"]}),
        lambda: client.delete("/api/photo-preferences", json={
            **species, "purpose": "highlights", "photo_id": photos["a2"],
        }),
        lambda: client.delete("/api/photo-preferences", json=best),
    ]
    states = [_highlight_rows(db)]
    for index, action in enumerate(actions):
        response = action()
        assert response.status_code == 200, response.get_json()
        assert client.get("/api/undo/status").json["count"] == index + 1
        states.append(_highlight_rows(db))
        assert states[-1] != states[-2]
    _settle_jobs(app)
    for expected in reversed(states[:-1]):
        assert client.post("/api/undo").status_code == 200
        assert _highlight_rows(db) == expected
    for expected in states[1:]:
        assert client.post("/api/redo").status_code == 200
        assert _highlight_rows(db) == expected


def test_highlight_no_op_preserves_redo_and_intervening_choice_wins(trips):
    app, db, _, photos = trips
    client = app.test_client()
    assert _add(client, photos["a1"]).status_code == 200
    assert _add(client, photos["a2"]).status_code == 200
    assert client.post("/api/undo").status_code == 200
    assert _add(client, photos["a1"]).get_json()["added"] is False
    assert client.post("/api/redo").status_code == 200
    _settle_jobs(app)
    # A choice from another workspace shares this species' global order.
    db.species_choices.record("Bald Eagle", photos["b1"], [photos["a2"]])
    db.commit()
    after = _highlight_rows(db)
    assert client.post("/api/undo").status_code == 409
    assert _highlight_rows(db) == after
    assert db.edit_history.list_recent()[0]["action_type"] == "decision_superseded"
