"""Highlights with photos that hold two species (issue #1298).

A photo with two detected subjects can carry two species. Highlights puts it
in each species' bucket, Confirm from a bucket adds that bucket's species
without touching the other, and Relabel from a bucket replaces only that
bucket's species.
"""

import pytest
from highlights_payload import photo_highlight_entries
from services import keyword_tagging
from services.edit_history import redo_last_undo, undo_last_edit


def _folder(db, path="/ms"):
    fid = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')",
        (path, path.strip("/")),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db._ws_id(), fid),
    )
    return fid


def _photo(db, fid, name, quality=0.8):
    return db.conn.execute(
        "INSERT INTO photos (folder_id, filename, quality_score, flag) "
        "VALUES (?, ?, ?, 'none')",
        (fid, name, quality),
    ).lastrowid


def _subjects(db, pid, count=2):
    return db.detections.save(
        pid,
        [{"box": {"x": 0.1 + 0.4 * i, "y": 0.1, "w": 0.3, "h": 0.3},
          "confidence": 0.9, "category": "animal"} for i in range(count)],
        detector_model="MDV6",
    )


def _pred(db, det, species, confidence):
    db.predictions.add(det, species, confidence, "m")
    db.commit()
    return db.conn.execute(
        "SELECT id FROM predictions WHERE detection_id = ? AND species = ?",
        (det, species),
    ).fetchone()["id"]


def _keywords(db, pid):
    return {kw["name"] for kw in db.photo_keywords.get_for_photo(pid)}


def _buckets(client, fid, confirmation="all"):
    data = client.get(
        f"/api/highlights?folder_id={fid}&confirmation={confirmation}"
        "&confidence_threshold=0.5"
    ).get_json()
    return data, {b["species"]: b for b in data["buckets"]}


def _teal_photo_with_wigeon_subject(db, fid):
    """A photo tagged Green-winged Teal whose second subject reads as a wigeon."""
    pid = _photo(db, fid, "pair.jpg")
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Green-winged Teal", is_species=True))
    db.commit()
    teal_det, wigeon_det = _subjects(db, pid)
    teal_pred = _pred(db, teal_det, "Green-winged Teal", 0.9)
    wigeon_pred = _pred(db, wigeon_det, "American Wigeon", 0.85)
    return pid, teal_pred, wigeon_pred


def test_photo_with_a_second_subject_joins_both_buckets(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid, _teal_pred, wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)

    data, buckets = _buckets(app.test_client(), fid)

    teal = buckets["Green-winged Teal"]["photos"]
    wigeon = buckets["American Wigeon"]["photos"]
    assert [p["id"] for p in teal] == [pid]
    assert [p["id"] for p in wigeon] == [pid]
    assert teal[0]["has_accepted_species"] is True
    assert wigeon[0]["has_accepted_species"] is False
    assert wigeon[0]["is_confirmable_prediction"] is True
    assert wigeon[0]["prediction_id"] == wigeon_pred
    assert wigeon[0]["bucket_species"] == "American Wigeon"
    # Each entry says what the photo is already tagged with.
    assert wigeon[0]["confirmed_species_list"] == ["Green-winged Teal"]
    # ...and every bucket it is in, so the page can refresh each one.
    for entry in (teal[0], wigeon[0]):
        assert entry["bucket_species_list"] == [
            "Green-winged Teal", "American Wigeon",
        ]
    # One photo, even though it shows in two buckets.
    assert data["meta"]["eligible"] == 1


def test_confirmation_filter_splits_one_photo_by_bucket(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    _teal_photo_with_wigeon_subject(db, fid)
    client = app.test_client()

    _data, confirmed = _buckets(client, fid, "confirmed")
    _data, unconfirmed = _buckets(client, fid, "unconfirmed")

    assert set(confirmed) == {"Green-winged Teal"}
    assert set(unconfirmed) == {"American Wigeon"}


def test_photo_tagged_with_two_species_is_confirmed_in_both(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "two-tags.jpg")
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Green-winged Teal", is_species=True))
    keyword_tagging.tag_photo(db, pid, db.keywords.add("American Wigeon", is_species=True))
    db.commit()

    _data, buckets = _buckets(app.test_client(), fid)

    for species in ("Green-winged Teal", "American Wigeon"):
        photos = buckets[species]["photos"]
        assert [p["id"] for p in photos] == [pid]
        assert photos[0]["has_accepted_species"] is True
    assert photo_highlight_entries(db, pid) and {
        e["species"] for e in photo_highlight_entries(db, pid)
    } == {"Green-winged Teal", "American Wigeon"}


def test_untagged_photo_with_two_subjects_is_a_candidate_for_each(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "untagged-pair.jpg")
    teal_det, wigeon_det = _subjects(db, pid)
    _pred(db, teal_det, "Green-winged Teal", 0.9)
    _pred(db, wigeon_det, "American Wigeon", 0.85)

    data, buckets = _buckets(app.test_client(), fid)

    assert [p["id"] for p in buckets["Green-winged Teal"]["photos"]] == [pid]
    assert [p["id"] for p in buckets["American Wigeon"]["photos"]] == [pid]
    assert data["unidentified"]["photo_count"] == 0


def test_keyword_the_model_disagrees_with_opens_no_prediction_bucket(app_and_db):
    """A user-corrected photo (keyword differs from its only subject's
    prediction) stays in its keyword's bucket alone, as before."""
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "corrected.jpg")
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Green-winged Teal", is_species=True))
    db.commit()
    (det,) = _subjects(db, pid, count=1)
    _pred(db, det, "Mallard", 0.95)

    _data, buckets = _buckets(app.test_client(), fid)

    assert set(buckets) == {"Green-winged Teal"}


def test_confirm_from_a_bucket_adds_that_species_and_keeps_the_other(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid, teal_pred, wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)
    client = app.test_client()

    resp = client.post(
        "/api/highlights/confirm",
        json={"photo_ids": [pid], "species": "American Wigeon"},
    )

    assert resp.status_code == 200
    body = resp.get_json()
    assert body["skipped"] == []
    assert [a["photo_id"] for a in body["affected"]] == [pid]
    assert _keywords(db, pid) >= {"Green-winged Teal", "American Wigeon"}
    ws = db._ws_id()
    assert db.predictions.get_review_status(wigeon_pred, ws) == "accepted"
    # The other subject's prediction is a different detection's decision.
    assert db.predictions.get_review_status(teal_pred, ws) == "pending"

    undone = undo_last_edit(db)
    assert undone["action_type"] == "prediction_accept"
    keywords = _keywords(db, pid)
    assert "Green-winged Teal" in keywords
    assert "American Wigeon" not in keywords


def test_confirm_from_a_bucket_skips_photos_already_tagged_with_it(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid, teal_pred, _wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)

    resp = app.test_client().post(
        "/api/highlights/confirm",
        json={"photo_ids": [pid], "species": "Green-winged Teal"},
    )

    assert resp.get_json()["skipped"] == [
        {"photo_id": pid, "reason": "already_confirmed"},
    ]
    assert db.predictions.get_review_status(teal_pred, db._ws_id()) == "pending"


def test_confirm_from_a_bucket_skips_photos_with_no_such_subject(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid, _teal_pred, _wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)

    resp = app.test_client().post(
        "/api/highlights/confirm",
        json={"photo_ids": [pid], "species": "Mallard"},
    )

    assert resp.get_json()["skipped"] == [
        {"photo_id": pid, "reason": "no_prediction"},
    ]
    assert "Mallard" not in _keywords(db, pid)


def test_confirm_rejects_a_blank_species(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "blank.jpg")

    resp = app.test_client().post(
        "/api/highlights/confirm", json={"photo_ids": [pid], "species": " "},
    )

    assert resp.status_code == 400


def test_relabel_from_a_bucket_replaces_only_that_species(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "relabel-pair.jpg")
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Green-winged Teal", is_species=True))
    keyword_tagging.tag_photo(db, pid, db.keywords.add("American Wigeon", is_species=True))
    db.commit()
    teal_det, wigeon_det = _subjects(db, pid)
    teal_pred = _pred(db, teal_det, "Green-winged Teal", 0.9)
    wigeon_pred = _pred(db, wigeon_det, "American Wigeon", 0.85)

    resp = app.test_client().post("/api/highlights/relabel", json={
        "photo_ids": [pid],
        "species": "Eurasian Wigeon",
        "from_species": "American Wigeon",
    })

    assert resp.status_code == 200
    assert resp.get_json()["rejected_prediction_ids"] == [wigeon_pred]
    keywords = _keywords(db, pid)
    assert {"Green-winged Teal", "Eurasian Wigeon"} <= keywords
    assert "American Wigeon" not in keywords
    ws = db._ws_id()
    assert db.predictions.get_review_status(teal_pred, ws) == "pending"
    history = db.edit_history.list_recent(limit=1)[0]
    assert history["action_type"] == "species_replace"
    assert history["description"] == (
        'Replaced "American Wigeon" with "Eurasian Wigeon" on 1 photos'
    )

    undo_last_edit(db)
    keywords = _keywords(db, pid)
    assert {"Green-winged Teal", "American Wigeon"} <= keywords
    assert "Eurasian Wigeon" not in keywords
    assert db.predictions.get_review_status(wigeon_pred, ws) == "pending"

    redo_last_undo(db)
    keywords = _keywords(db, pid)
    assert {"Green-winged Teal", "Eurasian Wigeon"} <= keywords
    assert "American Wigeon" not in keywords


def test_relabel_candidate_onto_a_species_the_photo_has_survives_undo(app_and_db):
    """Relabelling the wigeon candidate as the teal the photo already carries
    must not lose the teal keyword when undone."""
    app, db = app_and_db
    fid = _folder(db)
    pid, _teal_pred, wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)

    resp = app.test_client().post("/api/highlights/relabel", json={
        "photo_ids": [pid],
        "species": "Green-winged Teal",
        "from_species": "American Wigeon",
    })

    assert resp.status_code == 200
    assert resp.get_json()["rejected_prediction_ids"] == [wigeon_pred]
    assert "Green-winged Teal" in _keywords(db, pid)

    undo_last_edit(db)
    assert "Green-winged Teal" in _keywords(db, pid)
    assert db.predictions.get_review_status(wigeon_pred, db._ws_id()) == "pending"


def test_relabel_candidate_keeps_the_tagged_species(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid, teal_pred, wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)

    resp = app.test_client().post("/api/highlights/relabel", json={
        "photo_ids": [pid],
        "species": "Eurasian Wigeon",
        "from_species": "American Wigeon",
    })

    assert resp.status_code == 200
    assert {"Green-winged Teal", "Eurasian Wigeon"} <= _keywords(db, pid)
    ws = db._ws_id()
    assert db.predictions.get_review_status(wigeon_pred, ws) == "rejected"
    assert db.predictions.get_review_status(teal_pred, ws) == "pending"

    undo_last_edit(db)
    keywords = _keywords(db, pid)
    assert "Green-winged Teal" in keywords
    assert "Eurasian Wigeon" not in keywords


def test_relabel_response_returns_canonical_stored_species(app_and_db):
    """Lightbox retargets its active bucket to the response's ``species``, so
    a request submitted in a non-canonical case still points the still-open
    controls at the bucket the server actually created."""
    app, db = app_and_db
    fid = _folder(db)
    pid, _teal_pred, _wigeon_pred = _teal_photo_with_wigeon_subject(db, fid)

    resp = app.test_client().post("/api/highlights/relabel", json={
        "photo_ids": [pid],
        "species": "eurasian wigeon",
        "from_species": "American Wigeon",
    })

    assert resp.status_code == 200
    payload = resp.get_json()
    kid = payload["keyword_id"]
    stored = db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (kid,)
    ).fetchone()["name"]
    assert payload["species"] == stored


# -- which species a photo is a picture of (``species_presence``) -----------


def _tagged_photo(db, fid, name, species, birds, quality=0.8, flag="none"):
    """A photo tagged with ``species``, one detected region per
    ``(species, box, detector confidence)`` in ``birds``."""
    pid = _photo(db, fid, name, quality)
    db.conn.execute("UPDATE photos SET flag = ? WHERE id = ?", (flag, pid))
    for tag in species:
        keyword_tagging.tag_photo(db, pid, db.keywords.add(tag, is_species=True))
    db.commit()
    dets = db.detections.save(
        pid,
        [{"box": dict(zip("xywh", box, strict=True)), "confidence": conf,
          "category": "animal"} for _species, box, conf in birds],
        detector_model="MDV6",
    )
    for det, (bird, _box, _conf) in zip(dets, birds, strict=True):
        _pred(db, det, bird, 0.9)
    return pid


#: A big dunlin in the middle of the frame and a small plover in a corner.
_DUNLIN_WITH_PLOVER_BEHIND = [
    ("Dunlin", (0.3, 0.3, 0.4, 0.4), 0.9),
    ("Black-bellied Plover", (0.8, 0.1, 0.1, 0.1), 0.6),
]
_BOTH = ["Dunlin", "Black-bellied Plover"]


def test_a_pick_counts_only_for_the_species_the_photo_is_of(app_and_db):
    """A picked dunlin photo with a plover behind it leads Dunlin and sorts
    after the plover's own photos, without the pick's score bonus."""
    from services.species_choices import PhotoScope
    from species_best import SpeciesBestQuery, build_species_best_payload

    app, db = app_and_db
    fid = _folder(db)
    flock = _tagged_photo(
        db, fid, "flock.jpg", _BOTH, _DUNLIN_WITH_PLOVER_BEHIND,
        quality=0.9, flag="flagged",
    )
    portrait = _tagged_photo(
        db, fid, "plover.jpg", ["Black-bellied Plover"],
        [("Black-bellied Plover", (0.3, 0.3, 0.4, 0.4), 0.9)], quality=0.4,
    )

    _data, buckets = _buckets(app.test_client(), fid)

    dunlin, plover = buckets["Dunlin"], buckets["Black-bellied Plover"]
    assert [p["id"] for p in dunlin["photos"]] == [flock]
    assert dunlin["photos"][0]["species_presence"] == "subject"
    assert dunlin["best_decision"]["kind"] == "pick"
    assert dunlin["photos"][0]["highlight_score"] > dunlin["photos"][0]["highlight_base_score"]

    assert [p["id"] for p in plover["photos"]] == [portrait, flock]
    behind = plover["photos"][1]
    assert behind["species_presence"] == "in_frame"
    assert behind["subject_species_list"] == ["Dunlin"]
    assert behind["flag"] == "flagged"
    assert behind["highlight_score"] == behind["highlight_base_score"]
    assert behind["reasons"] == ["scored on another bird"]
    assert plover["best_decision"]["kind"] == "score"
    # The bucket ranks on its own photos' scores, not the dunlin photo's.
    assert plover["best_score"] == plover["photos"][0]["highlight_score"]

    best = build_species_best_payload(
        db, SpeciesBestQuery(scope=PhotoScope(folder_id=fid), per_species=5),
    )
    listed = {entry["species"]: entry["photos"] for entry in best["species"]}
    assert [p["id"] for p in listed["Black-bellied Plover"]] == [portrait, flock]
    assert listed["Black-bellied Plover"][1]["species_presence"] == "in_frame"
    assert listed["Black-bellied Plover"][1]["subject_species"] == ["Dunlin"]


def test_a_species_cropped_out_sorts_last_and_leads_only_with_nothing_else(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    cropped = _tagged_photo(
        db, fid, "cropped.jpg", _BOTH, _DUNLIN_WITH_PLOVER_BEHIND,
        quality=0.9, flag="flagged",
    )
    # The crop keeps the dunlin (center 0.5, 0.5) and drops the plover
    # (center 0.85, 0.15).
    db.set_photo_edit_recipe(
        cropped, {"crop": {"x": 0.25, "y": 0.25, "w": 0.5, "h": 0.5}},
    )
    uncropped = _tagged_photo(
        db, fid, "uncropped.jpg", _BOTH, _DUNLIN_WITH_PLOVER_BEHIND, quality=0.2,
    )
    db.commit()
    client = app.test_client()

    _data, buckets = _buckets(client, fid)

    plover = buckets["Black-bellied Plover"]
    assert [(p["id"], p["species_presence"]) for p in plover["photos"]] == [
        (uncropped, "in_frame"), (cropped, "outside_crop"),
    ]
    assert plover["best_decision"]["kind"] == "in_frame"
    assert plover["best_score"] is None
    assert [p["id"] for p in buckets["Dunlin"]["photos"]] == [cropped, uncropped]

    db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (uncropped,))
    db.commit()
    _data, buckets = _buckets(client, fid)
    assert buckets["Black-bellied Plover"]["best_decision"]["kind"] == "outside_crop"


def _region_ids(buckets):
    return {
        (species, p["filename"]): p["species_region_id"]
        for species, bucket in buckets.items() for p in bucket["photos"]
    }


def test_a_second_species_row_shows_its_own_region(app_and_db):
    """Each row's card shows the bird the row names: the primary subject's
    row keeps the whole photo, another species' row names its region."""
    app, db = app_and_db
    fid = _folder(db)
    pair = _photo(db, fid, "pair.jpg")
    drake_det, hen_det = _subjects(db, pair)
    _pred(db, drake_det, "Mandarin Duck", 0.92)
    _pred(db, hen_det, "Wood Duck", 0.8)
    behind = _tagged_photo(db, fid, "behind.jpg", _BOTH, _DUNLIN_WITH_PLOVER_BEHIND)
    plover_det = db.conn.execute(
        "SELECT id FROM detections WHERE photo_id = ? AND box_w < 0.2", (behind,),
    ).fetchone()["id"]

    _data, buckets = _buckets(app.test_client(), fid)

    assert _region_ids(buckets) == {
        ("Mandarin Duck", "pair.jpg"): None,
        ("Wood Duck", "pair.jpg"): hen_det,
        ("Dunlin", "behind.jpg"): None,
        # A small bird behind the subject is shown in its own row too.
        ("Black-bellied Plover", "behind.jpg"): plover_det,
    }


def test_a_card_keeps_the_whole_photo_without_a_region_of_its_own(app_and_db):
    """One species, a tag no region matches, and a cropped photo all keep
    the photo: there is no other bird to show, or the crop is the picture."""
    app, db = app_and_db
    fid = _folder(db)
    alone = _photo(db, fid, "alone.jpg")
    (only_det,) = _subjects(db, alone, count=1)
    _pred(db, only_det, "Mandarin Duck", 0.92)
    # Tagged with two species; the detector found only the dunlin.
    _tagged_photo(
        db, fid, "unlocated.jpg", _BOTH, [("Dunlin", (0.3, 0.3, 0.4, 0.4), 0.9)],
    )
    cropped = _tagged_photo(
        db, fid, "cropped.jpg", _BOTH, [
            ("Dunlin", (0.1, 0.3, 0.3, 0.3), 0.9),
            ("Black-bellied Plover", (0.55, 0.3, 0.3, 0.3), 0.8),
        ],
    )
    db.set_photo_edit_recipe(
        cropped, {"crop": {"x": 0.05, "y": 0.2, "w": 0.9, "h": 0.6}},
    )
    db.commit()

    _data, buckets = _buckets(app.test_client(), fid)

    assert set(_region_ids(buckets).values()) == {None}
    assert set(_region_ids(buckets)) == {
        ("Mandarin Duck", "alone.jpg"),
        ("Dunlin", "unlocated.jpg"), ("Black-bellied Plover", "unlocated.jpg"),
        ("Dunlin", "cropped.jpg"), ("Black-bellied Plover", "cropped.jpg"),
    }


def test_card_pages_carry_the_region_a_card_shows(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pair = _photo(db, fid, "pair.jpg")
    drake_det, hen_det = _subjects(db, pair)
    _pred(db, drake_det, "Mandarin Duck", 0.92)
    _pred(db, hen_det, "Wood Duck", 0.8)

    data = app.test_client().get(
        "/api/highlights?scope=workspace&view=cards&confidence_threshold=0.5"
    ).get_json()

    region = data["card_fields"].index("species_region_id")
    assert {
        bucket["species"]: bucket["card_rows"][0][region]
        for bucket in data["buckets"]
    } == {"Mandarin Duck": None, "Wood Duck": hen_det}


def test_a_chosen_highlight_leads_even_where_the_species_is_only_in_frame(app_and_db):
    """The rule orders what nobody chose; a highlight is the user's call."""
    app, db = app_and_db
    fid = _folder(db)
    flock = _tagged_photo(db, fid, "flock.jpg", _BOTH, _DUNLIN_WITH_PLOVER_BEHIND)
    portrait = _tagged_photo(
        db, fid, "plover.jpg", ["Black-bellied Plover"],
        [("Black-bellied Plover", (0.3, 0.3, 0.4, 0.4), 0.9)],
    )
    from services.species_choices import add_highlight
    add_highlight(db, "Black-bellied Plover", flock)
    db.commit()

    _data, buckets = _buckets(app.test_client(), fid)

    plover = buckets["Black-bellied Plover"]
    assert [p["id"] for p in plover["photos"]] == [flock, portrait]
    assert plover["best_decision"]["kind"] == "highlight"


def test_workspace_card_pages_share_one_stored_ranking(app_and_db, monkeypatch):
    import config
    from services import highlight_rankings

    app, db = app_and_db
    client = app.test_client()
    fid = _folder(db)
    pid, _, _ = _teal_photo_with_wigeon_subject(db, fid)
    calls = []
    rank = highlight_rankings.card_sections

    def count_rank(*args, **kwargs):
        calls.append(kwargs.get("only"))
        return rank(*args, **kwargs)

    monkeypatch.setattr(highlight_rankings, "card_sections", count_rank)
    url = "/api/highlights?scope=workspace&view=cards"
    data = client.get(url).get_json()
    full = client.get("/api/highlights?scope=workspace").get_json()
    for bucket, expected in zip(data["buckets"], full["buckets"], strict=True):
        card = dict(zip(data["card_fields"], bucket["card_rows"][0], strict=True))
        assert card == {field: expected["photos"][0][field] for field in card}
        page = client.get("/api/highlights/bucket", query_string={
            "view": "cards", "scope": "workspace", "species": bucket["species"],
        }).get_json()
        assert page["photos"] == [card]
    found = client.get(url + "&species=wigeon").get_json()
    assert [b["species"] for b in found["buckets"]] == ["American Wigeon"]
    # The page, each section page and the species search read one ranking.
    assert calls == [None]

    # The global detector floor lives outside SQLite. Raising it removes
    # the predicted wigeon membership and keeps the teal keyword.
    config.set("detector_confidence", 0.99)
    assert [b["species"] for b in client.get(url).get_json()["buckets"]] == ["Green-winged Teal"]
    assert calls == [None, None]
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (pid,))
    db.commit()
    assert client.get(url).get_json()["buckets"] == []
    # One photo changed, so only its section was ranked again.
    assert calls == [None, None, {"Green-winged Teal"}]


#: A drake and a hen side by side, the drake the primary subject: both are
#: subjects of the photo, and Process measured the drake.
_DRAKE_AND_HEN = [
    ("Mandarin Duck", (0.1, 0.3, 0.4, 0.4), 0.9),
    ("Wood Duck", (0.55, 0.3, 0.35, 0.35), 0.8),
]


def test_a_second_subject_is_not_ranked_by_the_first_birds_score(app_and_db):
    """The pair's score is the drake's. In the Wood Duck row the pair has no
    score: it follows the hen's own scored and unanalyzed photos, and says
    whose score the photo carries."""
    app, db = app_and_db
    fid = _folder(db)
    pair = _tagged_photo(db, fid, "pair.jpg", [], _DRAKE_AND_HEN, quality=0.95)
    hen = [("Wood Duck", (0.3, 0.3, 0.4, 0.4), 0.9)]
    alone = _tagged_photo(db, fid, "alone.jpg", [], hen, quality=0.2)
    unscored = _tagged_photo(db, fid, "unscored.jpg", [], hen, quality=None)

    _data, buckets = _buckets(app.test_client(), fid)

    wood = buckets["Wood Duck"]
    assert [p["id"] for p in wood["photos"]] == [alone, unscored, pair]
    entry = wood["photos"][-1]
    assert entry["species_presence"] == "subject"
    assert entry["scored_on_other_subject"] is True
    assert entry["is_analyzed"] is False
    assert entry["highlight_score"] == 0
    assert entry["reasons"] == ["scored on another bird"]
    # Process would give the unscored photo a score; it would not give the
    # pair one for this species.
    assert wood["unanalyzed_count"] == 1
    assert wood["best_decision"]["kind"] == "score"

    drake = buckets["Mandarin Duck"]["photos"][0]
    assert drake["scored_on_other_subject"] is False
    assert drake["is_analyzed"] is True
    assert drake["highlight_score"] > 0
    assert "scored on another bird" not in drake["reasons"]


def test_a_sharp_bird_does_not_make_the_blurred_animal_behind_it_lead(app_and_db):
    """The classifier misnames the horse behind a phoebe, so the photo stays a
    horse photo. The sharpness is the phoebe's, and an unmeasured photo of a
    horse alone leads the horse's row."""
    app, db = app_and_db
    fid = _folder(db)
    phoebe = _tagged_photo(db, fid, "phoebe.jpg", ["Horse", "Say's Phoebe"], [], quality=0.95)
    [bird, animal] = db.detections.save(phoebe, [
        {"box": dict(zip("xywh", box, strict=True)), "confidence": conf, "category": "animal"}
        for box, conf in (((0.46, 0.45, 0.05, 0.08), 0.95), ((0.6, 0.1, 0.4, 0.23), 0.85))
    ], detector_model="megadetector-v6")
    _pred(db, bird, "Say's Phoebe", 0.99)
    _pred(db, animal, "Fulvous Whistling-Duck", 0.2)
    horse = _tagged_photo(db, fid, "horse.jpg", ["Horse"], [], quality=None)

    _data, buckets = _buckets(app.test_client(), fid)

    assert [p["id"] for p in buckets["Horse"]["photos"]] == [horse, phoebe]
    assert buckets["Horse"]["photos"][-1]["scored_on_other_subject"] is True
    assert buckets["Say's Phoebe"]["photos"][0]["is_analyzed"] is True


def test_a_row_of_second_subjects_is_in_capture_order_until_one_is_picked(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    first = _tagged_photo(db, fid, "first.jpg", [], _DRAKE_AND_HEN, quality=0.2)
    second = _tagged_photo(db, fid, "second.jpg", [], _DRAKE_AND_HEN, quality=0.9)
    db.conn.execute(
        "UPDATE photos SET timestamp = '2026-01-01T10:00:0' || ? WHERE id = ?",
        (1, first),
    )
    db.conn.execute(
        "UPDATE photos SET timestamp = '2026-01-01T10:00:0' || ? WHERE id = ?",
        (2, second),
    )
    db.commit()
    client = app.test_client()

    _data, buckets = _buckets(client, fid)

    wood = buckets["Wood Duck"]
    assert [p["id"] for p in wood["photos"]] == [first, second]
    assert wood["best_decision"]["kind"] == "unanalyzed"
    assert wood["unanalyzed_count"] == 0
    # The drake's row still ranks the same photos by their score.
    assert [p["id"] for p in buckets["Mandarin Duck"]["photos"]] == [second, first]

    # The pair is a picture of both ducks, so a pick counts for the hen too.
    db.conn.execute("UPDATE photos SET flag = 'flagged' WHERE id = ?", (second,))
    db.commit()
    _data, buckets = _buckets(client, fid)
    wood = buckets["Wood Duck"]
    assert [p["id"] for p in wood["photos"]] == [second, first]
    assert wood["best_decision"]["kind"] == "pick"


def test_score_region_uses_active_prompt_even_when_rank_and_tags_disagree(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pair = _tagged_photo(db, fid, "pair.jpg", ["Mandarin Duck", "Wood Duck", "Mallard"], _DRAKE_AND_HEN)
    db.conn.execute("UPDATE photos SET active_mask_variant='sam', mask_path='pair.png' WHERE id=?", (pair,))
    db.conn.execute(
        """INSERT INTO photo_masks (photo_id, variant, path, created_at, detector_model,
                                    prompt_x, prompt_y, prompt_w, prompt_h, subject_size)
           VALUES (?, 'sam', 'pair.png', 0, 'MDV6', 0.55, 0.3, 0.35, 0.35, 10)""", (pair,),
    )
    db.commit()
    drake, hen = [r[0] for r in db.conn.execute(
        "SELECT id FROM detections WHERE photo_id=? ORDER BY box_x", (pair,),
    )]
    client = app.test_client()
    _, buckets = _buckets(client, fid)
    regions = {s: b["photos"][0]["score_region"] for s, b in buckets.items()}
    assert regions["Wood Duck"] == {"measured": hen, "candidate": hen, "status": "same"}
    assert regions["Mandarin Duck"] == {"measured": hen, "candidate": drake, "status": "different"}
    assert regions["Mallard"] == {"measured": hen, "candidate": None, "status": "unknown"}
    db.conn.execute("UPDATE photo_masks SET path='stale.png' WHERE photo_id=?", (pair,))
    db.commit()
    _, buckets = _buckets(client, fid)
    assert buckets["Mandarin Duck"]["photos"][0]["score_region"] == {
        "measured": None, "candidate": drake, "status": "unknown",
    }


def test_single_species_still_warns_when_the_unclassified_bird_supplied_the_score(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    expected = {"same.jpg": None}
    for name, measured_x in (("different.jpg", 0.5), ("same.jpg", 0.1)):
        pid = _photo(db, fid, name)
        first, second = _subjects(db, pid)
        _pred(db, first, "Wood Duck", 0.9)
        db.conn.execute("UPDATE photos SET active_mask_variant='sam', mask_path=? WHERE id=?", (name, pid))
        db.conn.execute(
            """INSERT INTO photo_masks (photo_id, variant, path, created_at, detector_model,
                                        prompt_x, prompt_y, prompt_w, prompt_h, subject_size)
               VALUES (?, 'sam', ?, 0, 'MDV6', ?, 0.1, 0.3, 0.3, 10)""", (pid, name, measured_x),
        )
        if name == "different.jpg":
            expected[name] = {"measured": second, "candidate": first, "status": "different"}
    db.commit()
    _, buckets = _buckets(app.test_client(), fid)
    assert set(buckets) == {"Wood Duck"}
    regions = {p["filename"]: p["score_region"] for p in buckets["Wood Duck"]["photos"]}
    assert regions == expected


@pytest.mark.parametrize("scored", [True, False])
def test_supported_measurement_leads_unsupported_scores_but_picks_and_choices_win(app_and_db, scored):
    app, db = app_and_db
    fid = _folder(db)
    ids = []
    for name, guess, quality in (("leaf", "Wrentit", .95), ("bare", None, .9), ("bird", "Mallard", .65)):
        pid = _photo(db, fid, f"{name}.jpg", quality)
        keyword_tagging.tag_photo(db, pid, db.keywords.add("Mallard", is_species=True))
        (det,) = _subjects(db, pid, 1)
        if guess:
            _pred(db, det, guess, .9)
        db.conn.execute("UPDATE photos SET active_mask_variant='sam', mask_path=? WHERE id=?", (name, pid))
        db.conn.execute(
            """INSERT INTO photo_masks (photo_id, variant, path, created_at, detector_model,
                                        prompt_x, prompt_y, prompt_w, prompt_h, subject_size)
               VALUES (?, 'sam', ?, 0, 'MDV6', 0.1, 0.1, 0.3, 0.3, 0.05)""", (pid, name),
        )
        ids.append((pid, det))
        if not scored:  # Measured, with the quality score still to be written.
            db.conn.execute("UPDATE photos SET quality_score=NULL, subject_tenengrad=? WHERE id=?",
                            (quality * 1000, pid))
    db.commit()
    (leaf, _), (bare, region), (bird, _) = ids
    client = app.test_client()

    def ranked():
        return _buckets(client, fid)[1]["Mallard"]["photos"]

    photos = ranked()
    assert [p["id"] for p in photos] == [bird, leaf, bare]
    assert photos[0]["highlight_score"] < photos[1]["highlight_score"]
    assert all(any("no matching species" in reason for reason in p["reasons"]) for p in photos[1:])
    db.subjects.set_choice(bare, region)
    db.commit()
    assert ranked()[0]["id"] == bare
    db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (leaf,))
    db.commit()
    assert ranked()[0]["id"] == leaf
