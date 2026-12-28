"""The best photo of each species within a scope, and the choices behind it.

One eagle is photographed on two trips. Choosing the best eagle of each trip
must not claim more than the trip: across both trips the two winners are tied
until someone compares them, and every surface (the best-of-each-species
list, Highlights, the Life List, the top-highlight badge) shows the same
photo for the same set.
"""

import json

import pytest
from highlights_payload import HighlightsQuery, build_highlights_payload, build_life_list_payload
from services import catalog_deletion, keyword_tagging
from services.species_choices import PhotoScope, choose_best, contenders_in_scope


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


def _photo(db, fid, name, timestamp, quality=0.5, species="Bald Eagle"):
    pid = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, timestamp, quality_score, flag) "
        "VALUES (?, ?, ?, ?, 'none')",
        (fid, name, timestamp, quality),
    ).lastrowid
    if species:
        keyword_tagging.tag_photo(db, pid, db.keywords.add(species, is_species=True))
    return pid


@pytest.fixture
def trips(app_and_db):
    """Two trips with two eagles each; the second of each scores higher."""
    app, db = app_and_db
    first = _folder(db, "/trip-2024")
    second = _folder(db, "/trip-2025")
    photos = {
        "a1": _photo(db, first, "a1.jpg", "2024-05-01T08:00:00", 0.4),
        "a2": _photo(db, first, "a2.jpg", "2024-05-01T08:01:00", 0.9),
        "b1": _photo(db, second, "b1.jpg", "2025-05-01T08:00:00", 0.3),
        "b2": _photo(db, second, "b2.jpg", "2025-05-01T08:01:00", 0.8),
    }
    db.commit()
    return app, db, {"first": first, "second": second}, photos


def _best(client, **params):
    data = client.get("/api/species-best", query_string=params).get_json()
    return data, {entry["species"]: entry for entry in data["species"]}


def _choose(client, **body):
    return client.post("/api/species-best/choose", json=body)


def test_unchosen_species_lead_with_vireos_score(trips):
    app, _db, _folders, photos = trips

    data, species = _best(app.test_client())

    eagle = species["Bald Eagle"]
    assert [p["id"] for p in eagle["photos"]] == [photos["a2"]]
    assert eagle["decision"]["kind"] == "score"
    assert eagle["decision"]["contender_ids"] == []
    assert eagle["photo_count"] == 4
    assert data["meta"]["guessed"] == 1
    assert data["meta"]["highlighted"] == 0
    assert data["meta"]["needs_comparison"] == 0


def test_a_choice_within_a_trip_leads_that_trip_and_records_who_and_why(trips):
    app, _db, folders, photos = trips
    client = app.test_client()

    response = _choose(
        client, species="Bald Eagle", photo_id=photos["a1"],
        folder_id=folders["first"], source="claude", reason="eye is sharp",
    )

    assert response.status_code == 200
    assert response.get_json()["over"] == []
    _data, species = _best(client, folder_id=folders["first"])
    decision = species["Bald Eagle"]["decision"]
    assert decision["kind"] == "highlight"
    assert decision["photo_id"] == photos["a1"]
    assert decision["source"] == "claude"
    assert decision["reason"] == "eye is sharp"
    assert species["Bald Eagle"]["photos"][0]["is_highlighted"] is True
    # The other trip has no chosen photo, so Vireo's score still leads it.
    _data, species = _best(client, folder_id=folders["second"])
    assert species["Bald Eagle"]["decision"]["kind"] == "score"
    assert species["Bald Eagle"]["photos"][0]["id"] == photos["b2"]


def test_winners_of_two_trips_tie_until_compared(trips):
    app, _db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], folder_id=folders["second"])

    data, species = _best(client)

    decision = species["Bald Eagle"]["decision"]
    assert decision["kind"] == "tie"
    # The newest choice is shown while the tie stands.
    assert decision["photo_id"] == photos["b1"]
    assert decision["tied_photo_ids"] == [photos["b1"], photos["a1"]]
    assert data["meta"]["needs_comparison"] == 1
    # Each trip is settled on its own.
    for folder, winner in (("first", "a1"), ("second", "b1")):
        _data, scoped = _best(client, folder_id=folders[folder])
        assert scoped["Bald Eagle"]["decision"]["kind"] == "highlight"
        assert scoped["Bald Eagle"]["decision"]["photo_id"] == photos[winner]

    response = _choose(
        client, species="Bald Eagle", photo_id=photos["a1"], over=[photos["b1"]],
        reason="cleaner background",
    )

    assert response.get_json()["over"] == [photos["b1"]]
    data, species = _best(client)
    decision = species["Bald Eagle"]["decision"]
    assert decision["kind"] == "highlight"
    assert decision["photo_id"] == photos["a1"]
    assert decision["reason"] == "cleaner background"
    assert decision["contender_ids"] == [photos["a1"], photos["b1"]]
    assert data["meta"]["needs_comparison"] == 0
    # The second trip still leads with its own winner.
    _data, scoped = _best(client, folder_id=folders["second"])
    assert scoped["Bald Eagle"]["decision"]["photo_id"] == photos["b1"]


def test_a_scoped_choice_beats_only_the_chosen_photos_in_the_scope(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], folder_id=folders["second"])

    response = _choose(
        client, species="Bald Eagle", photo_id=photos["a2"], folder_id=folders["first"],
    )

    assert response.get_json()["over"] == [photos["a1"]]
    assert contenders_in_scope(db, "Bald Eagle", PhotoScope(folder_id=folders["first"])) == [
        photos["a2"], photos["a1"],
    ]
    _data, species = _best(client)
    assert species["Bald Eagle"]["decision"]["kind"] == "tie"
    assert species["Bald Eagle"]["decision"]["tied_photo_ids"] == [photos["a2"], photos["b1"]]


def test_a_scoped_choice_refuses_a_photo_outside_the_scope(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])

    response = _choose(
        client, species="Bald Eagle", photo_id=photos["b1"], folder_id=folders["first"],
    )

    assert response.status_code == 400
    assert "not in the supplied scope" in response.get_json()["error"]
    # The first trip's choice stands; b1 recorded no out-of-scope comparison.
    comparisons = [(c.better, c.worse) for c in db.species_choices.comparisons("Bald Eagle")]
    assert comparisons == []
    assert db.get_species_representatives(eligible_only=True)["Bald Eagle"] == photos["a1"]


def test_a_newer_choice_supersedes_the_comparison_it_contradicts(trips):
    app, db, _folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], over=[photos["b1"]])

    response = _choose(client, species="Bald Eagle", photo_id=photos["b1"], over=[photos["a1"]])

    assert response.get_json()["superseded"] == [
        {"better_photo_id": photos["a1"], "worse_photo_id": photos["b1"]},
    ]
    comparisons = db.species_choices.comparisons("Bald Eagle")
    assert [(c.better, c.worse) for c in comparisons] == [(photos["b1"], photos["a1"])]
    _data, species = _best(client)
    assert species["Bald Eagle"]["decision"]["photo_id"] == photos["b1"]
    assert species["Bald Eagle"]["decision"]["kind"] == "highlight"


def test_a_rule_tree_scopes_the_list_to_a_year(trips):
    app, _db, _folders, photos = trips
    client = app.test_client()
    year = json.dumps([
        {"field": "timestamp", "op": "between", "value": ["2025-01-01", "2025-12-31"]},
    ])

    data, species = _best(client, rules=year, per_species=5)

    assert [p["id"] for p in species["Bald Eagle"]["photos"]] == [photos["b2"], photos["b1"]]
    assert data["meta"]["photos_considered"] == 2

    _choose(client, species="Bald Eagle", photo_id=photos["b1"], rules=json.loads(year))
    _data, species = _best(client, rules=year, per_species=5)
    assert [p["id"] for p in species["Bald Eagle"]["photos"]] == [photos["b1"], photos["b2"]]
    assert [p["is_highlighted"] for p in species["Bald Eagle"]["photos"]] == [True, False]


def test_a_collection_scopes_the_list(trips):
    app, db, _folders, photos = trips
    collection_id = db.collections.add(
        "Keepers", json.dumps([{"field": "photo_ids", "value": [photos["a1"], photos["b1"]]}]),
    )
    db.commit()

    _data, species = _best(app.test_client(), collection_id=collection_id)

    assert [p["id"] for p in species["Bald Eagle"]["photos"]] == [photos["a1"]]
    assert species["Bald Eagle"]["photo_count"] == 2


def test_one_species_can_be_asked_for_by_name(trips):
    app, db, folders, _photos = trips
    _photo(db, folders["first"], "o.jpg", "2024-05-02T08:00:00", 0.7, species="Osprey")
    db.commit()

    data, species = _best(app.test_client(), species="osprey")

    assert list(species) == ["Osprey"]
    assert data["meta"]["species_count"] == 1


def test_unconfirmed_species_are_left_out_and_counted(trips):
    app, db, folders, _photos = trips
    pid = _photo(db, folders["first"], "m.jpg", "2024-05-03T08:00:00", 0.7, species=None)
    det = db.detections.save(
        pid, [{"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.3},
               "confidence": 0.9, "category": "animal"}],
        detector_model="MDV6",
    )[0]
    db.predictions.add(det, "Merlin", 0.95, "m")
    db.commit()
    client = app.test_client()

    data, species = _best(client)

    assert "Merlin" not in species
    assert data["meta"]["unconfirmed_species_omitted"] == 1

    data, species = _best(client, include_unconfirmed="1")

    assert species["Merlin"]["is_confirmed"] is False
    assert species["Merlin"]["photos"][0]["is_confirmed"] is False
    assert data["meta"]["unconfirmed_species_omitted"] == 0


def test_a_rejected_chosen_photo_stops_leading(trips):
    app, db, _folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"])
    db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (photos["a1"],))
    db.commit()

    _data, species = _best(client)

    assert species["Bald Eagle"]["decision"]["kind"] == "score"
    assert species["Bald Eagle"]["photos"][0]["id"] == photos["a2"]


def test_set_representative_is_a_choice_over_every_other_chosen_photo(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], folder_id=folders["second"])

    response = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
        "photo_id": photos["a1"],
    })

    assert response.status_code == 200
    _data, species = _best(client)
    assert species["Bald Eagle"]["decision"]["kind"] == "highlight"
    assert species["Bald Eagle"]["decision"]["photo_id"] == photos["a1"]
    assert db.get_species_representatives(eligible_only=True)["Bald Eagle"] == photos["a1"]


def test_every_surface_leads_with_the_same_photo(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], folder_id=folders["second"])
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])
    # a1 was chosen last, so it leads the tie; the comparison overrides that.
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], over=[photos["a1"]],
            source="claude", reason="closer")

    _data, species = _best(client)
    assert species["Bald Eagle"]["decision"]["photo_id"] == photos["b1"]

    highlights = build_highlights_payload(db, HighlightsQuery(scope="workspace"))
    bucket = next(b for b in highlights["buckets"] if b["species"] == "Bald Eagle")
    assert bucket["photos"][0]["id"] == photos["b1"]
    assert bucket["preferred_photo_id"] == photos["b1"]
    assert bucket["best_decision"]["kind"] == "highlight"

    life_list = build_life_list_payload(db)
    entry = next(e for e in life_list["species"] if e["species"] == "Bald Eagle")
    assert entry["best"]["id"] == photos["b1"]
    assert entry["preferred_photo_id"] == photos["b1"]
    assert entry["best_source"] == "highlight"
    assert entry["best_decision"]["kind"] == "highlight"
    assert entry["best_decision"]["source"] == "claude"

    assert db.get_species_representatives(eligible_only=True)["Bald Eagle"] == photos["b1"]
    detail = client.get(f"/api/photos/{photos['b1']}").get_json()
    assert detail["species_representatives"][0]["is_species_representative"] is True
    detail = client.get(f"/api/photos/{photos['a1']}").get_json()
    assert detail["species_representatives"][0]["is_species_representative"] is False


def test_life_list_reports_an_uncompared_pair_as_a_tie(trips):
    _app, db, folders, photos = trips
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a1"], scope=PhotoScope(folder_id=folders["first"]))
        choose_best(db, "Bald Eagle", photos["b1"], scope=PhotoScope(folder_id=folders["second"]))

    entry = next(
        e for e in build_life_list_payload(db)["species"] if e["species"] == "Bald Eagle"
    )

    assert entry["best_decision"]["kind"] == "tie"
    assert entry["best_decision"]["tied_photo_ids"] == [photos["b1"], photos["a1"]]
    assert entry["best"]["id"] == photos["b1"]


def test_rank_traverses_through_representatives_in_unlinked_folders(trips):
    # The hidden intermediary in b1 > a2 > b2 breaks a tie between visible photos.
    app, db, folders, photos = trips
    first_ws = db._ws_id()
    db.conn.execute(
        "DELETE FROM workspace_folders "
        "WHERE workspace_id = ? AND folder_id = ?",
        (first_ws, folders["first"]),
    )
    db.commit()
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a2"], over=[photos["b2"]])
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["b2"])
        choose_best(db, "Bald Eagle", photos["b1"], over=[photos["a2"]])

    _data, species = _best(app.test_client())

    decision = species["Bald Eagle"]["decision"]
    assert decision["kind"] == "highlight"
    assert decision["photo_id"] == photos["b1"]


def test_life_list_rank_traverses_through_hidden_representatives(trips):
    # The Life List should resolve b1 > a2 > b2 even when a2 is hidden.
    _app, db, folders, photos = trips
    first_ws = db._ws_id()
    db.conn.execute(
        "DELETE FROM workspace_folders "
        "WHERE workspace_id = ? AND folder_id = ?",
        (first_ws, folders["first"]),
    )
    db.commit()
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a2"], over=[photos["b2"]])
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["b2"])
        choose_best(db, "Bald Eagle", photos["b1"], over=[photos["a2"]])

    entry = next(
        e for e in build_life_list_payload(db)["species"] if e["species"] == "Bald Eagle"
    )

    assert entry["best_decision"]["kind"] == "highlight"
    assert entry["best"]["id"] == photos["b1"]


def test_life_list_rank_ignores_representatives_no_longer_tagged(trips):
    # b1 > a2 and a2 > a1, but a2 was relabeled off Bald Eagle. The
    # species_representatives row for a2 is kept for undo, but the Life
    # List ranks only the chosen photos it can show, and a chain hopping
    # through a2 must not survive the relabel. b1 and a1 therefore stay
    # tied until someone compares them directly.
    _app, db, _folders, photos = trips
    eagle_kw = db.keywords.add("Bald Eagle", is_species=True)
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a1"])
        choose_best(db, "Bald Eagle", photos["a2"], over=[photos["a1"]])
        choose_best(db, "Bald Eagle", photos["b1"], over=[photos["a2"]])
        keyword_tagging.untag_photo(db, photos["a2"], eagle_kw)

    entry = next(
        e for e in build_life_list_payload(db)["species"] if e["species"] == "Bald Eagle"
    )

    assert entry["best_decision"]["kind"] == "tie"
    assert set(entry["best_decision"]["tied_photo_ids"]) == {photos["a1"], photos["b1"]}


def test_clearing_a_species_representatives_forgets_its_choices(trips):
    app, db, _folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], over=[photos["b1"]])

    response = client.delete("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
    })

    assert response.status_code == 200
    assert db.species_choices.comparisons("Bald Eagle") == []
    assert db.species_choices.notes() == {}


def test_deleting_a_photo_removes_its_comparisons(trips):
    app, db, _folders, photos = trips
    _choose(app.test_client(), species="Bald Eagle", photo_id=photos["a1"], over=[photos["b1"]])

    catalog_deletion.delete_photos(db, [photos["b1"]])

    assert db.species_choices.comparisons("Bald Eagle") == []
    assert list(db.species_choices.notes()) == [photos["a1"]]


@pytest.mark.parametrize(("body", "status", "message"), [
    ({"photo_id": 1}, 400, "species required"),
    ({"species": "Bald Eagle", "photo_id": "1"}, 400, "photo_id must be an integer"),
    ({"species": "Bald Eagle", "photo_id": True}, 400, "photo_id must be an integer"),
    ({"species": "Bald Eagle", "photo_id": 999999}, 404, "Unknown photo ids"),
    ({"species": "Bald Eagle", "over": "all"}, 400, "over must be a list"),
    ({"species": "Bald Eagle", "over": [999999]}, 404, "Unknown photo ids"),
    ({"species": "Bald Eagle", "source": "x" * 61}, 400, "source must be at most"),
    ({"species": "Bald Eagle", "folder_id": "trip"}, 400, "folder_id must be an integer"),
    ({"species": "Bald Eagle", "rules": {"nope": 1}}, 400, "rules must be"),
    ({"species": "Bald Eagle", "collection_id": 424242}, 400, "collection not found"),
    ({"species": "Bald Eagle", "over": [], "folder_id": 1}, 400, "not both"),
    ({"species": "Osprey"}, 400, "confirm the species"),
])
def test_choose_rejects_what_it_cannot_record(trips, body, status, message):
    app, db, _folders, photos = trips
    body = {"photo_id": photos["a1"], **body}

    response = _choose(app.test_client(), **body)

    assert response.status_code == status
    assert message in response.get_json()["error"]
    assert db.species_choices.notes() == {}
    assert db.species_curation.get_representative_lists() == {}


def test_list_rejects_a_malformed_scope(trips):
    app, _db, _folders, _photos = trips
    client = app.test_client()

    assert client.get("/api/species-best?rules=%7Bnot-json").status_code == 400
    assert client.get("/api/species-best?folder_id=x").status_code == 400
    assert client.get("/api/species-best?collection_id=424242").status_code == 400


def test_the_routes_are_aliased_for_headless_reviewers(trips):
    app, _db, _folders, photos = trips
    client = app.test_client()
    headers = {"X-Vireo-Token": "test-token-123"}

    chosen = client.post(
        "/api/v1/species-best/choose", headers=headers,
        json={"species": "Bald Eagle", "photo_id": photos["a1"], "source": "claude"},
    )
    listed = client.get("/api/v1/species-best", headers=headers)

    assert chosen.status_code == 200
    assert listed.get_json()["species"][0]["decision"]["source"] == "claude"


def test_a_comparison_survives_renaming_the_species(trips):
    app, db, _folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["b1"])
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], over=[photos["b1"]],
            source="claude", reason="closer")
    # Choosing b1 again in a scope without a1 makes it the newest choice, so
    # only the comparison keeps a1 ahead.
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], over=[])
    keyword_id = db.keywords.add("Bald Eagle", is_species=True)
    db.commit()

    response = client.put(f"/api/keywords/{keyword_id}", json={"name": "American Bald Eagle"})

    assert response.status_code == 200, response.get_json()
    _data, species = _best(client)
    decision = species["American Bald Eagle"]["decision"]
    assert decision["kind"] == "highlight"
    assert decision["photo_id"] == photos["a1"]
    assert decision["contender_ids"] == [photos["a1"], photos["b1"]]
    assert (decision["source"], decision["reason"]) == ("claude", "closer")


def test_clearing_one_species_keeps_another_species_choices(trips):
    app, db, folders, photos = trips
    osprey = _photo(db, folders["first"], "o.jpg", "2024-05-02T08:00:00", 0.7, species="Osprey")
    db.commit()
    client = app.test_client()
    _choose(client, species="Osprey", photo_id=osprey, reason="only one")
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], over=[photos["b1"]])

    client.delete("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
    })

    assert db.species_choices.comparisons("Bald Eagle") == []
    assert list(db.species_choices.notes()) == [osprey]


def test_set_representative_with_a_folder_claims_only_that_folder(trips):
    app, _db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])
    _choose(client, species="Bald Eagle", photo_id=photos["b1"], folder_id=folders["second"])

    response = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
        "photo_id": photos["a2"], "folder_id": folders["first"],
    })

    assert response.status_code == 200
    assert response.get_json()["over"] == [photos["a1"]]
    _data, species = _best(client)
    assert species["Bald Eagle"]["decision"]["kind"] == "tie"
    assert species["Bald Eagle"]["decision"]["tied_photo_ids"] == [photos["a2"], photos["b1"]]


def test_set_representative_refuses_a_folder_that_is_not_one(trips):
    app, db, _folders, photos = trips

    response = app.test_client().post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
        "photo_id": photos["a1"], "folder_id": "everywhere",
    })

    assert response.status_code == 400
    assert db.species_curation.get_representative_lists() == {}


def test_set_representative_refuses_a_winner_outside_the_folder(trips):
    # /api/v1 is a headless surface, so a caller can send any (photo, folder)
    # pair. The winner must belong to the scope, or the stored comparisons
    # would claim an out-of-scope photo beat representatives in a folder
    # where it was never shown.
    app, db, folders, photos = trips
    client = app.test_client()
    _choose(client, species="Bald Eagle", photo_id=photos["a1"], folder_id=folders["first"])

    response = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
        "photo_id": photos["b1"], "folder_id": folders["first"],
    })

    assert response.status_code == 400
    assert "not in the supplied scope" in response.get_json()["error"]
    comparisons = [(c.better, c.worse) for c in db.species_choices.comparisons("Bald Eagle")]
    assert comparisons == []
    assert db.get_species_representatives(eligible_only=True)["Bald Eagle"] == photos["a1"]


def test_reason_links_follow_renames_and_respect_the_filtered_row(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    other = photos["b2"]
    reason = f"More detail than [photo:{other}] at 1/2000."
    assert _choose(client, species="Bald Eagle", photo_id=photos["a1"],
                   over=[], reason=reason).status_code == 200

    def decision(**params):
        page = client.get("/api/highlights/bucket", query_string={
            "species": "Bald Eagle", "limit": 1, **params,
        }).get_json()
        assert [p["id"] for p in page["photos"]] == [photos["a1"]]
        assert page["best_decision"]["reason"] == reason
        return page["best_decision"]["reason_parts"]

    assert decision(scope="workspace", view="cards") == [
        "More detail than ", {"id": other, "filename": "b2.jpg"}, " at 1/2000.",
    ]
    with db.transaction():
        db.conn.execute("UPDATE photos SET filename='renamed.jpg' WHERE id=?", (other,))
    assert decision(scope="workspace", view="cards")[1]["filename"] == "renamed.jpg"
    assert "".join(decision(folder_id=folders["first"])) == "More detail than another photo at 1/2000."


def test_existing_reason_resolves_only_standalone_photo_numbers_in_the_row(trips):
    app, db, folders, photos = trips
    with db.transaction():
        db.conn.execute(
            "INSERT INTO photos (id, folder_id, filename, quality_score) VALUES (?, ?, ?, ?)",
            (123456, folders["first"], "DSC_8880.NEF", 0.5),
        )
        keyword_tagging.tag_photo(db, 123456, db.keywords.add("Bald Eagle", is_species=True))
    client = app.test_client()
    prefix = "ISO 123456, 1/123456, DSC_123456.NEF, 2025, 999999. Finer eye detail than "
    assert _choose(client, species="Bald Eagle", photo_id=photos["a1"], over=[],
                   reason=prefix + "123456.").status_code == 200
    _, species = _best(client)
    assert species["Bald Eagle"]["decision"]["reason_parts"] == [
        prefix, {"id": 123456, "filename": "DSC_8880.NEF"}, ".",
    ]


def test_a_bucket_page_carries_the_decision_for_its_order(trips):
    app, _db, _folders, photos = trips
    client = app.test_client()

    page = client.get(
        "/api/highlights/bucket?scope=workspace&species=Bald%20Eagle"
    ).get_json()

    assert page["best_decision"]["kind"] == "score"
    assert page["best_decision"]["photo_id"] == page["photos"][0]["id"]

    _choose(client, species="Bald Eagle", photo_id=photos["b1"], reason="in flight")
    page = client.get(
        "/api/highlights/bucket?scope=workspace&species=Bald%20Eagle"
    ).get_json()

    assert page["best_decision"]["kind"] == "highlight"
    assert page["best_decision"]["reason"] == "in flight"
    assert page["photos"][0]["id"] == photos["b1"]


@pytest.mark.parametrize("visual", [False, True])
def test_collection_highlights_scope_counts_paging_and_choices(trips, monkeypatch, visual):
    from services.visual_scope import VisualScope

    app, db, _, photos = trips
    members = [photos["a1"], photos["b1"]]
    rules = [{"field": "photo_ids", "value": members}]
    visual_json = None
    if visual:
        visual_json = json.dumps({"prompt": "flying eagles", "strength": "balanced"})
        monkeypatch.setattr(VisualScope, "resolve", lambda *args, **kwargs: (
            {"status": "ok"}, members, {},
        ))
    with db.transaction():
        cid = db.collections.add("Trip highlights", json.dumps([] if visual else rules), visual_json)
    client = app.test_client()
    for pid in [photos["a2"], photos["b1"]]:
        _choose(client, species="Bald Eagle", photo_id=pid, over=[])
    params = {"collection_id": cid, "limit_per_bucket": 1}
    payload = client.get("/api/highlights", query_string=params).get_json()
    assert payload["scope"] == "collection"
    assert payload["meta"]["total_in_scope"] == payload["meta"]["eligible"] == 2
    bucket, = payload["buckets"]
    assert bucket["has_more"]
    page = client.get("/api/highlights/bucket", query_string={
        **params, "species": "Bald Eagle", "offset": 1,
    }).get_json()
    assert {p["id"] for p in bucket["photos"] + page["photos"]} == set(members)
    choice = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle",
        "photo_id": photos["a1"], "collection_id": cid,
    })
    assert choice.get_json()["over"] == [photos["b1"]]


def test_unavailable_visual_collection_cannot_broaden_highlights(trips, monkeypatch):
    from services.visual_scope import VisualScope

    app, db, _, photos = trips
    monkeypatch.setattr(VisualScope, "resolve", lambda *args, **kwargs: (
        {"status": "no_embeddings"}, None, None,
    ))
    with db.transaction():
        cid = db.collections.add("Flying eagles", "[]", json.dumps({"prompt": "flying eagles"}))
    client = app.test_client()
    params = {"collection_id": cid, "species": "Bald Eagle"}
    for url in ["/api/highlights", "/api/highlights/bucket"]:
        assert client.get(url, query_string=params).status_code == 400
    response = client.post("/api/photo-preferences", json={
        **params, "purpose": "species_representative", "photo_id": photos["a1"],
    })
    assert response.status_code == 400
    assert db.species_choices.notes() == {}


@pytest.fixture
def missing_trip(trips):
    """The second trip's drive is unmounted; it also holds the only Osprey
    and one rejected eagle."""
    app, db, folders, photos = trips
    photos["osprey"] = _photo(db, folders["second"], "o1.jpg", "2025-05-01T09:00:00", 0.7, "Osprey")
    photos["rejected"] = _photo(db, folders["second"], "b3.jpg", "2025-05-01T08:02:00", 0.2)
    db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (photos["rejected"],))
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (folders["second"],))
    db.commit()
    return app, db, folders, photos


def test_photos_in_a_folder_marked_missing_are_counted_not_listed(missing_trip):
    app, _db, folders, photos = missing_trip

    data, species = _best(app.test_client(), per_species=10)

    assert list(species) == ["Bald Eagle"]
    eagle = species["Bald Eagle"]
    assert {p["id"] for p in eagle["photos"]} == {photos["a1"], photos["a2"]}
    assert eagle["photo_count"] == 2
    assert eagle["missing_folder_photo_count"] == 2
    missing = data["meta"]["missing_folders"]
    # Two eagles and the osprey; the rejected eagle would not be listed anyway.
    assert missing["photo_count"] == 3
    assert missing["species"] == ["Osprey"]
    assert missing["species_count"] == 1
    assert missing["folders"] == [{
        "id": folders["second"], "name": "trip-2025", "path": "/trip-2025",
        "status": "missing", "photo_count": 3,
    }]
    assert missing["note"] == (
        "3 photos are not listed: their folder is marked missing (/trip-2025). "
        "1 species confirmed on them is not in this list. Reconnect the drive, "
        "then choose Review on the missing folders notice and Check Again to "
        "include them."
    )


def test_missing_folder_counts_follow_the_scope_and_the_species_asked_for(missing_trip):
    app, _db, folders, _photos = missing_trip
    client = app.test_client()

    data, species = _best(client, folder_id=folders["first"])
    assert data["meta"]["missing_folders"] == {
        "photo_count": 0, "species_count": 0, "species": [], "folders": [], "note": None,
    }
    assert species["Bald Eagle"]["missing_folder_photo_count"] == 0

    data, species = _best(client, folder_id=folders["second"])
    assert species == {}
    assert data["meta"]["missing_folders"]["photo_count"] == 3
    assert data["meta"]["missing_folders"]["species"] == ["Bald Eagle", "Osprey"]

    data, _species = _best(client, species="Bald Eagle")
    missing = data["meta"]["missing_folders"]
    assert (missing["photo_count"], missing["species"]) == (2, [])
    assert [f["photo_count"] for f in missing["folders"]] == [2]

    data, species = _best(client, species="Osprey")
    missing = data["meta"]["missing_folders"]
    assert species == {}
    assert (missing["photo_count"], missing["species"]) == (1, ["Osprey"])

    rules = json.dumps([{
        "field": "timestamp", "op": "between", "value": ["2024-01-01", "2024-12-31"],
    }])
    data, _species = _best(client, rules=rules)
    assert data["meta"]["missing_folders"]["photo_count"] == 0
    rules = json.dumps([{
        "field": "timestamp", "op": "between", "value": ["2025-01-01", "2025-12-31"],
    }])
    data, species = _best(client, rules=rules)
    assert species == {}
    assert data["meta"]["missing_folders"]["photo_count"] == 3


def test_a_collection_scope_counts_its_members_in_a_missing_folder(missing_trip):
    app, db, _folders, photos = missing_trip
    members = [photos["a1"], photos["b1"], photos["osprey"]]
    with db.transaction():
        cid = db.collections.add(
            "Both trips", json.dumps([{"field": "photo_ids", "value": members}]),
        )

    data, species = _best(app.test_client(), collection_id=cid)

    assert species["Bald Eagle"]["photo_count"] == 1
    assert species["Bald Eagle"]["missing_folder_photo_count"] == 1
    assert data["meta"]["missing_folders"]["photo_count"] == 2
    assert data["meta"]["missing_folders"]["species"] == ["Osprey"]


def _species_page(client, **params):
    data = client.get("/api/highlights", query_string=params).get_json()
    return data, {bucket["species"]: bucket for bucket in data["buckets"]}


def _offline_by_id(bucket):
    return {photo["id"]: photo["offline"] for photo in bucket["photos"]}


def test_the_species_page_ranks_the_photos_of_a_missing_folder_and_says_they_are_offline(missing_trip):
    app, db, folders, photos = missing_trip
    client = app.test_client()

    data, species = _species_page(client, scope="workspace")

    assert list(species) == ["Bald Eagle", "Osprey"]
    assert _offline_by_id(species["Bald Eagle"]) == {
        photos["a2"]: False, photos["b2"]: True, photos["a1"]: False, photos["b1"]: True,
    }
    assert _offline_by_id(species["Osprey"]) == {photos["osprey"]: True}
    # Every photo but the rejected one is ranked. None is left out for its folder.
    meta = data["meta"]
    assert meta["total_in_scope"] == db.conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0]
    assert meta["eligible"] == meta["total_in_scope"] - 1
    assert (meta["offline_photos"], meta["missing_folder_photos"]) == (3, 0)

    data, species = _species_page(client, folder_id=folders["first"])
    assert _offline_by_id(species["Bald Eagle"]) == {photos["a2"]: False, photos["a1"]: False}
    assert data["meta"]["offline_photos"] == 0

    data, species = _species_page(client, folder_id=folders["second"])
    assert list(species) == ["Bald Eagle", "Osprey"]
    assert (data["meta"]["total_in_scope"], data["meta"]["offline_photos"]) == (4, 3)

    # The confirmed-species selection reads its sightings the same way.
    def sightings(**options):
        return {row["id"] for row in db.species_curation.get_life_list_candidates("Osprey", **options)}

    assert sightings() == set()
    assert sightings(include_offline_folders=True) == {photos["osprey"]}


def test_the_stored_species_ranking_holds_the_photos_of_a_missing_folder(missing_trip):
    app, _db, _folders, photos = missing_trip

    data = app.test_client().get("/api/highlights?scope=workspace&view=cards").get_json()

    fields = data["card_fields"]
    cards = {
        row[fields.index("id")]: row[fields.index("offline")]
        for bucket in data["buckets"] for row in bucket["card_rows"]
    }
    assert cards == {
        photos["a1"]: False, photos["a2"]: False,
        photos["b1"]: True, photos["b2"]: True, photos["osprey"]: True,
    }
    assert (data["meta"]["offline_photos"], data["meta"]["missing_folder_photos"]) == (3, 0)


def test_a_highlight_stays_chosen_on_the_species_page_while_its_folder_is_missing(trips):
    app, db, folders, photos = trips
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["b2"])
        db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (folders["second"],))
    client = app.test_client()

    _data, species = _species_page(client, scope="workspace")

    eagle = species["Bald Eagle"]
    assert eagle["preferred_photo_id"] == photos["b2"]
    assert [(p["id"], p["is_highlighted"]) for p in eagle["photos"]][0] == (photos["b2"], True)
    # The list an export is made from still holds only photos it can read.
    _data, best = _best(client, per_species=10)
    assert {p["id"] for p in best["Bald Eagle"]["photos"]} == {photos["a1"], photos["a2"]}


def test_choosing_the_best_photo_on_the_species_page_beats_a_highlight_in_a_missing_folder(trips):
    app, db, folders, photos = trips
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["b2"])
        db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (folders["second"],))
    client = app.test_client()

    chosen = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle", "photo_id": photos["a2"],
    })

    assert chosen.status_code == 200
    assert chosen.get_json()["over"] == [photos["b2"]]
    _data, species = _species_page(client, scope="workspace")
    ranked = [(p["id"], p["highlight_rank"]) for p in species["Bald Eagle"]["photos"] if p["is_highlighted"]]
    assert ranked == [(photos["a2"], 1), (photos["b2"], 2)]


def test_a_highlight_in_a_missing_folder_can_still_win_a_comparison(trips):
    app, db, folders, photos = trips
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a2"], scope=PhotoScope(folder_id=folders["first"]))
        choose_best(db, "Bald Eagle", photos["b2"], scope=PhotoScope(folder_id=folders["second"]))
        db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (folders["second"],))
    client = app.test_client()
    pair = [photos["a2"], photos["b2"]]

    _data, species = _species_page(client, scope="workspace")
    decision = species["Bald Eagle"]["best_decision"]
    assert (decision["kind"], sorted(decision["tied_photo_ids"])) == ("tie", pair)

    chosen = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle", "photo_id": photos["b2"],
        "rules": [{"field": "photo_ids", "value": pair}],
    })

    assert chosen.status_code == 200
    _data, species = _species_page(client, scope="workspace")
    ranked = [(p["id"], p["highlight_rank"]) for p in species["Bald Eagle"]["photos"] if p["is_highlighted"]]
    assert ranked == [(photos["b2"], 1), (photos["a2"], 2)]


def test_a_photo_in_a_missing_folder_cannot_become_a_highlight(missing_trip):
    app, _db, _folders, photos = missing_trip

    response = app.test_client().post("/api/species-highlights", json={
        "species": "Bald Eagle", "photo_id": photos["b1"],
    })

    assert response.status_code == 400


@pytest.mark.parametrize("view", [None, "cards"])
def test_the_species_page_counts_offline_photos_among_the_eligible_ones(missing_trip, view):
    """The summary line says "N of the X eligible in offline folders", so the
    count follows the identification filter as the listed photos do."""
    app, db, folders, photos = missing_trip
    photos["unnamed"] = _photo(db, folders["second"], "u1.jpg", "2025-05-01T10:00:00", 0.6, species=None)
    db.commit()
    client = app.test_client()

    def counts(confirmation):
        params = {"scope": "workspace", "confirmation": confirmation, **({"view": view} if view else {})}
        meta = client.get("/api/highlights", query_string=params).get_json()["meta"]
        return meta["eligible"], meta["offline_photos"]

    # Offline: two eagles, the Osprey and the unnamed photo. Reachable: two
    # eagles and the three unnamed photos every test catalog starts with.
    assert counts("all") == (9, 4)
    assert counts("confirmed") == (5, 3)
    assert counts("unconfirmed") == (4, 1)
    with db.transaction():
        db.conn.execute("UPDATE folders SET status = 'ok' WHERE id = ?", (folders["second"],))
    assert counts("unconfirmed") == (4, 0)


def test_a_reason_link_to_a_photo_in_a_missing_folder_says_it_is_offline(trips):
    app, db, folders, photos = trips
    client = app.test_client()
    reason = f"Sharper than [photo:{photos['b2']}]."
    assert _choose(client, species="Bald Eagle", photo_id=photos["a1"], over=[], reason=reason).status_code == 200
    with db.transaction():
        db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (folders["second"],))

    def link(**params):
        page = client.get("/api/highlights/bucket", query_string={
            "species": "Bald Eagle", "limit": 1, "scope": "workspace", **params,
        }).get_json()
        # The referenced photo is beyond the one loaded card.
        assert [p["id"] for p in page["photos"]] == [photos["a1"]]
        return page["best_decision"]["reason_parts"][1]

    offline = {"id": photos["b2"], "filename": "b2.jpg", "offline": True}
    assert link(view="cards") == offline
    assert link() == offline
    with db.transaction():
        db.conn.execute("UPDATE folders SET status = 'ok' WHERE id = ?", (folders["second"],))
    assert link(view="cards") == {"id": photos["b2"], "filename": "b2.jpg"}


def test_a_visual_collection_on_the_species_page_matches_photos_in_a_missing_folder(missing_trip, monkeypatch):
    from services.visual_scope import VisualScope

    app, db, _folders, photos = missing_trip
    asked = []

    def resolve(self, db, rules, visual, **options):
        """Match every photo the search may look at."""
        offline = options["include_offline_folders"]
        asked.append(offline)
        ids = db.collections.query_photo_ids(
            rules, collection_id=options["collection_id"], include_offline_folders=offline,
        )
        return {"status": "ok"}, ids, {}

    monkeypatch.setattr(VisualScope, "resolve", resolve)
    with db.transaction():
        cid = db.collections.add("Raptors", "[]", json.dumps({"prompt": "raptors", "strength": "balanced"}))

    _data, species = _species_page(app.test_client(), collection_id=cid)

    assert asked == [True]
    assert _offline_by_id(species["Osprey"]) == {photos["osprey"]: True}
    assert _offline_by_id(species["Bald Eagle"]) == {
        photos["a2"]: False, photos["b2"]: True, photos["a1"]: False, photos["b1"]: True,
    }


@pytest.fixture
def burst(app_and_db):
    """One folder: a four-frame eagle burst, a frame a minute later, and a
    two-frame burst after that. The burst frames outscore the single frame."""
    app, db = app_and_db
    folder = _folder(db, "/coast")
    frames = (
        ("DSC_0001.jpg", "2025-05-01T08:00:00", 0.80),
        ("DSC_0002.jpg", "2025-05-01T08:00:00", 0.95),
        ("DSC_0003.jpg", "2025-05-01T08:00:01", 0.90),
        ("DSC_0004.jpg", "2025-05-01T08:00:01", 0.85),
        ("DSC_0020.jpg", "2025-05-01T08:01:00", 0.50),
        ("DSC_0040.jpg", "2025-05-01T08:05:00", 0.30),
        ("DSC_0041.jpg", "2025-05-01T08:05:01", 0.40),
    )
    photos = {name[4:8]: _photo(db, folder, name, stamp, quality) for name, stamp, quality in frames}
    db.commit()
    return app, db, folder, photos


def test_the_default_list_fills_with_frames_of_one_burst(burst):
    app, _db, _folder_id, photos = burst

    data, species = _best(app.test_client(), per_species=3)

    eagle = species["Bald Eagle"]
    assert [p["id"] for p in eagle["photos"]] == [photos["0002"], photos["0003"], photos["0004"]]
    assert eagle["photo_count"] == 7
    assert "distinct_photo_count" not in eagle
    assert "burst_frame_count" not in eagle["photos"][0]
    assert data["meta"]["distinct_bursts"] is False


def test_distinct_bursts_lists_the_best_frame_of_each_burst(burst):
    app, _db, _folder_id, photos = burst

    data, species = _best(app.test_client(), per_species=3, distinct_bursts=1)

    eagle = species["Bald Eagle"]
    assert [p["id"] for p in eagle["photos"]] == [photos["0002"], photos["0020"], photos["0041"]]
    assert [p["burst_frame_count"] for p in eagle["photos"]] == [4, 1, 2]
    assert [p["burst_frame_ids"] for p in eagle["photos"]] == [
        [photos["0003"], photos["0004"], photos["0001"]], [], [photos["0040"]],
    ]
    # photo_count still counts every photo of the species.
    assert eagle["photo_count"] == 7
    assert eagle["distinct_photo_count"] == 3
    assert eagle["decision"]["photo_id"] == photos["0002"]
    assert data["meta"]["distinct_bursts"] is True


def test_a_burst_is_one_moment_even_when_another_species_frame_joins_it(burst):
    """The burst is the folder's run of frames, not the species' own photos:
    frames of another bird in the middle do not split it."""
    app, db, folder, photos = burst
    db.conn.execute(
        "DELETE FROM photo_keywords WHERE photo_id IN (?, ?)", (photos["0002"], photos["0003"]),
    )
    osprey = db.keywords.add("Osprey", is_species=True)
    keyword_tagging.tag_photo(db, photos["0002"], osprey)
    keyword_tagging.tag_photo(db, photos["0003"], osprey)
    db.commit()

    _data, species = _best(app.test_client(), per_species=5, distinct_bursts=1, folder_id=folder)

    eagle = species["Bald Eagle"]
    assert eagle["photos"][0]["id"] == photos["0004"]
    assert eagle["photos"][0]["burst_frame_ids"] == [photos["0001"]]
    assert eagle["distinct_photo_count"] == 3
    assert species["Osprey"]["photos"][0]["burst_frame_ids"] == [photos["0003"]]


@pytest.mark.parametrize("scope", ["workspace", "folder", "collection"])
def test_highlights_year_intersects_scope_and_pages(trips, scope):
    app, db, folders, photos = trips
    client = app.test_client()
    with db.transaction():
        end = _photo(db, folders["first"], "late.jpg", "2025-12-31T23:59:59.999999")
        start = _photo(db, folders["first"], "early.jpg", "2025-01-01T00:00:00")
        _photo(db, folders["first"], "undated.jpg", None)
        _photo(db, folders["first"], "later.jpg", "2026-01-01T00:00:00")
        cid = db.collections.add("eagles", json.dumps([{
            "field": "photo_ids", "value": [end, start, photos["a1"]],
        }]))
        choose_best(db, "Bald Eagle", photos["a1"])
    selected = {"folder": {"folder_id": folders["first"]}, "collection": {"collection_id": cid},
                "workspace": {"scope": "workspace", "view": "cards"}}[scope]
    params = {**selected, "year": "2025", "limit_per_bucket": 1, "include_collections": 1}
    data = client.get("/api/highlights", query_string=params).get_json()
    assert data["years"] == ["2026", "2025", "2024"]
    expected = {end, start}
    if scope == "workspace":
        expected.update([photos["b1"], photos["b2"]])
    assert data["meta"]["total_in_scope"] == data["meta"]["eligible"] == len(expected)
    bucket, = data["buckets"]
    page = client.get("/api/highlights/bucket", query_string={
        **params, "species": "Bald Eagle", "offset": 1,
    }).get_json()
    assert {p["id"] for p in bucket["photos"] + page["photos"]} == expected
    assert client.get("/api/highlights", query_string={
        **params, "highlight_selection": "yes",
    }).get_json()["buckets"] == []


def test_annual_favorite_and_comparisons_leave_unseen_highlights_tied(trips):
    app, db, _, photos = trips
    client = app.test_client()
    with db.transaction():
        for photo_id in photos.values():
            choose_best(db, "Bald Eagle", photo_id, over=[])
    base = {"purpose": "species_representative", "species": "Bald Eagle"}
    annual = client.post("/api/photo-preferences", json={**base, "year": 2025, "photo_id": photos["b1"]})
    assert annual.get_json()["over"] == [photos["b2"]]
    pair = [photos["a1"], photos["b1"]]
    choice = client.post("/api/photo-preferences", json={
        **base, "photo_id": pair[0], "rules": [{"field": "photo_ids", "value": pair}],
    })
    assert choice.get_json()["over"] == [pair[1]]
    assert set(_best(client)[1]["Bald Eagle"]["decision"]["tied_photo_ids"]) == {photos["a1"], photos["a2"]}
    # An annual choice can still trail a previously selected all-time favorite.
    client.post("/api/photo-preferences", json={**base, "photo_id": pair[0]})
    annual = client.post("/api/photo-preferences", json={**base, "year": "2025", "photo_id": pair[1]})
    assert annual.get_json()["workspace_leader"] == pair[0]


@pytest.mark.parametrize("year", ["", "bad", "2025-01", 2025, "2025"])
def test_invalid_or_wrong_year_cannot_promote_a_photo(trips, year):
    app, db, _, photos = trips
    client = app.test_client()
    response = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": "Bald Eagle", "photo_id": photos["a1"], "year": year,
    })
    assert response.status_code == 400
    assert db.species_curation.get_highlights() == {}


def test_favorites_can_prefer_opposite_photos_for_two_species(trips):
    app, db, _folders, photos = trips
    client = app.test_client()
    first, second = photos["a1"], photos["a2"]
    heron, egret = "Great Blue Heron", "Snowy Egret"
    with db.transaction():
        for name in (heron, egret):
            keyword = db.keywords.add(name, is_species=True)
            for pid in (first, second):
                keyword_tagging.tag_photo(db, pid, keyword)
                db.set_species_representative(name, pid)

    response = client.post("/api/photo-preferences", json={
        "purpose": "species_representative", "species": heron, "photo_id": first,
        "rules": [{"field": "photo_ids", "value": [first, second]}],
    })
    assert response.get_json()["over"] == [second]
    assert _best(client)[1][egret]["decision"]["kind"] == "tie"
    response = _choose(client, species=egret, photo_id=second, over=[first])
    assert response.get_json()["superseded"] == []

    _, best = _best(client)
    life_list = {e["species"]: e for e in build_life_list_payload(db)["species"]}
    detail = client.get(f"/api/photos/{first}").get_json()
    ranks = {e["species"]: e["highlight_rank"] for e in detail["highlight_list"]}
    for name, winner, runner_up in ((heron, first, second), (egret, second, first)):
        assert best[name]["decision"]["kind"] == "highlight"
        assert best[name]["decision"]["contender_ids"] == [winner, runner_up]
        assert life_list[name]["best"]["id"] == winner
        assert life_list[name]["best_decision"]["kind"] == "highlight"
        assert db.get_species_representatives(eligible_only=True)[name] == winner
        assert ranks[name] == (1 if winner == first else 2)

    # Reversing one order twice must not supersede the other species' choice.
    egret_order = db.species_choices.comparisons(egret)
    for pid in (second, first):
        response = client.patch("/api/species-highlights/order", json={
            "species": heron, "photo_id": pid, "direction": "up",
        })
        assert response.get_json()["moved"] is True
        assert db.species_choices.comparisons(egret) == egret_order
    client.delete("/api/photo-preferences", json={"purpose": "species_representative", "species": heron})
    assert db.species_choices.comparisons(heron) == []
    assert db.species_choices.comparisons(egret) == egret_order


def test_shared_middle_photo_cannot_join_comparisons_across_species(trips):
    app, db, folders, photos = trips
    first, middle, last = photos["a1"], photos["b1"], photos["a2"]
    with db.transaction():
        other = db.keywords.add("Golden Eagle", is_species=True)
        for pid in (first, middle, last):
            keyword_tagging.tag_photo(db, pid, other)
            for species in ("Bald Eagle", "Golden Eagle"):
                db.set_species_representative(species, pid)
        choose_best(db, "Bald Eagle", first, over=[middle])
        choose_best(db, "Golden Eagle", middle, over=[last])

    _, best = _best(app.test_client(), folder_id=folders["first"])
    for name in ("Bald Eagle", "Golden Eagle"):
        assert set(best[name]["decision"]["tied_photo_ids"]) == {first, last}
    result = choose_best(db, "Bald Eagle", last, over=[first])
    assert result["superseded"] == []
    assert len(db.species_choices.comparisons("Bald Eagle")) == 2
    assert len(db.species_choices.comparisons("Golden Eagle")) == 1


@pytest.mark.parametrize("source", ["claude-fable-5-2", "gpt-6.3-astra", "Codex"])
def test_only_current_machine_choices_can_be_reconsidered(trips, source):
    _, db, _, photos = trips

    def decisions():
        life = build_life_list_payload(db)["species"]
        highlights = build_highlights_payload(db, HighlightsQuery(scope="workspace"))["buckets"]
        return [entry["best_decision"] for entry in [*life, *highlights] if entry["species"] == "Bald Eagle"]

    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a1"], source=source, reason="Clear eye")
    assert [d["agent_selected"] for d in decisions()] == [True, True]
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a1"])
    # The older explanation remains visible even though the user chose it again.
    for decision in decisions():
        assert decision["source"] == source
        assert not decision.get("agent_selected")


def test_unknown_sources_and_mixed_highlights_stay_pinned(trips):
    _, db, _, photos = trips
    with db.transaction():
        choose_best(db, "Bald Eagle", photos["a1"], source="Claudius", reason="GPT suggested this")
        choose_best(db, "Bald Eagle", photos["a2"], source="gpt-6")
    eagle = next(e for e in build_life_list_payload(db)["species"] if e["species"] == "Bald Eagle")
    assert not eagle["best_decision"].get("agent_selected")
