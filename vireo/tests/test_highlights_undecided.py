"""The rows under Highlights' species rows.

A photo no species row takes is not just "unidentified". When its
classifier's top two guesses together reach the page's confidence, the photo
is between those two species and joins that pair's row, where one click
labels the whole row. A photo with a lone weak guess joins the
low-confidence row, and only a photo with no guess stays unidentified.
"""

from services.edit_history import undo_last_edit
from species_memberships import undecided_pair


def _folder(db, path="/undecided"):
    fid = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')",
        (path, path.strip("/")),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db._ws_id(), fid),
    )
    return fid


def _photo(db, fid, name, guesses=(), quality=0.8):
    """A photo with one detected animal and the classifier's ``guesses``
    (``(species, confidence)``, best first) stored the way a run stores them."""
    pid = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, quality_score, flag) "
        "VALUES (?, ?, ?, 'none')",
        (fid, name, quality),
    ).lastrowid
    if guesses:
        det = db.detections.save(
            pid,
            [{"box": {"x": 0.2, "y": 0.2, "w": 0.3, "h": 0.3},
              "confidence": 0.9, "category": "animal"}],
            detector_model="MDV6",
        )[0]
        for rank, (species, confidence) in enumerate(guesses):
            db.predictions.add(
                det, species, confidence, "m",
                status="pending" if rank == 0 else "alternative",
            )
    db.commit()
    return pid


def _highlights(client, fid, extra=""):
    return client.get(f"/api/highlights?folder_id={fid}{extra}").get_json()


def _rows(data):
    return {row["key"]: row for row in data["undecided"]}


def _keywords(db, pid):
    return {kw["name"] for kw in db.photo_keywords.get_for_photo(pid)}


def _status(db, pid, species):
    return db.conn.execute(
        """SELECT COALESCE(r.status, 'pending') FROM predictions pr
           JOIN detections d ON d.id = pr.detection_id
           LEFT JOIN prediction_review r ON r.prediction_id = pr.id
           WHERE d.photo_id = ? AND pr.species = ?""",
        (pid, species),
    ).fetchone()[0]


SOCIAL, RUSTY = "Social Flycatcher", "Rusty-margined Flycatcher"
PAIR_KEY = f"__pair__:{RUSTY}|{SOCIAL}"


def _subject(species, confidence, second=None, second_confidence=None, **extra):
    return {
        "detection_id": 1, "prediction_id": 1, "species": species,
        "confidence": confidence, "detector_confidence": 0.9, "detector_model": "MDV6",
        "runner_up_species": second, "runner_up_confidence": second_confidence, **extra,
    }


def test_two_guesses_that_together_reach_the_threshold_are_a_pair():
    subject = _subject(SOCIAL, 0.5, RUSTY, 0.3)
    assert undecided_pair([subject], None, 0.7) == ((SOCIAL, 0.5), (RUSTY, 0.3))
    # Together under the threshold: a third species is as likely as either.
    assert undecided_pair([subject], None, 0.85) is None


def test_a_lone_guess_is_not_a_pair():
    assert undecided_pair([_subject(SOCIAL, 0.5)], None, 0.3) is None
    assert undecided_pair([], None, 0.3) is None


def test_two_names_for_one_species_are_not_a_pair():
    subject = _subject("Verdin", 0.5, "Desert Verdin", 0.3)
    assert undecided_pair([subject], lambda name: "Verdin", 0.7) is None


def test_a_whole_frame_guess_is_not_a_pair():
    """No animal was detected, so its percentages are shares of scenery."""
    subject = _subject(SOCIAL, 0.5, RUSTY, 0.3, detector_model="full-image")
    assert undecided_pair([subject], None, 0.7) is None


def test_photos_between_the_same_two_species_share_a_row(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    first = _photo(db, fid, "a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)])
    # The other way round is the same choice.
    second = _photo(db, fid, "b.jpg", [(RUSTY, 0.6), (SOCIAL, 0.2)], quality=0.7)
    lone = _photo(db, fid, "c.jpg", [("Hoatzin", 0.2), ("Great Kiskadee", 0.1)])
    single = _photo(db, fid, "d.jpg", [("Limpkin", 0.4)])
    blank = _photo(db, fid, "e.jpg")

    data = _highlights(app.test_client(), fid)

    assert data["buckets"] == []
    rows = _rows(data)
    assert list(rows) == [PAIR_KEY, "__low_confidence__"]
    pair = rows[PAIR_KEY]
    assert pair["kind"] == "pair"
    assert pair["options"] == [RUSTY, SOCIAL]
    assert pair["photo_count"] == 2
    assert [p["id"] for p in pair["photos"]] == [first, second]
    # Each photo's confidences run in the row's species order.
    assert [p["pair_confidences"] for p in pair["photos"]] == [[0.3, 0.5], [0.6, 0.2]]
    assert pair["avg_confidence"] == 0.8
    low = rows["__low_confidence__"]
    assert sorted(p["id"] for p in low["photos"]) == [lone, single]
    # Only the photo whose run kept one guess cannot be checked for a pair.
    assert low["single_guess_count"] == 1
    assert [p["id"] for p in data["unidentified"]["photos"]] == [blank]
    assert data["unidentified"]["photo_count"] == 1
    assert data["meta"]["confidence_threshold"] == 0.7


def test_a_second_model_naming_the_same_species_is_not_a_runner_up(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "a.jpg", [(SOCIAL, 0.5)])
    det = db.conn.execute("SELECT id FROM detections WHERE photo_id = ?", (pid,)).fetchone()[0]
    db.predictions.add(det, SOCIAL, 0.4, "another-model")
    db.commit()

    data = _highlights(app.test_client(), fid)

    assert list(_rows(data)) == ["__low_confidence__"]
    assert data["undecided"][0]["photos"][0]["runner_up_species"] is None


def test_the_confidence_slider_decides_what_counts_as_a_pair(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    _photo(db, fid, "a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)])
    client = app.test_client()

    assert list(_rows(_highlights(client, fid, "&confidence_threshold=0.9"))) == ["__low_confidence__"]
    # At 0.5 the top guess opens the species row itself.
    data = _highlights(client, fid, "&confidence_threshold=0.5")
    assert [b["species"] for b in data["buckets"]] == [SOCIAL]
    assert data["undecided"] == []


def test_species_filter_keeps_the_pairs_naming_the_species(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    _photo(db, fid, "a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)])
    _photo(db, fid, "b.jpg", [("Limpkin", 0.4)])
    _photo(db, fid, "c.jpg")
    client = app.test_client()

    named = _highlights(client, fid, "&species=social")
    assert list(_rows(named)) == [PAIR_KEY]
    assert named["unidentified"]["photo_count"] == 0

    everything = _highlights(client, fid, "&species=unidentified")
    assert list(_rows(everything)) == [PAIR_KEY, "__low_confidence__"]
    assert everything["unidentified"]["photo_count"] == 1


def test_bucket_endpoint_pages_each_row_by_its_key(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pair_ids = [
        _photo(db, fid, f"p{i}.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)], quality=0.9 - i / 100)
        for i in range(3)
    ]
    blank = _photo(db, fid, "blank.jpg")
    client = app.test_client()

    page = client.get(
        "/api/highlights/bucket", query_string={
            "folder_id": fid, "species": PAIR_KEY, "offset": 1, "limit": 1,
        },
    ).get_json()
    assert [p["id"] for p in page["photos"]] == [pair_ids[1]]
    assert page["photo_count"] == 3
    assert page["has_more"] is True

    rest = client.get(
        "/api/highlights/bucket",
        query_string={"folder_id": fid, "species": "__unidentified__"},
    ).get_json()
    assert [p["id"] for p in rest["photos"]] == [blank]

    missing = client.get(
        "/api/highlights/bucket",
        query_string={"folder_id": fid, "species": "__pair__:Limpkin|Sora"},
    )
    assert missing.status_code == 404


def test_workspace_cards_carry_the_same_rows(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    pid = _photo(db, fid, "a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)])
    blank = _photo(db, fid, "b.jpg")
    client = app.test_client()

    data = client.get("/api/highlights?scope=workspace&view=cards").get_json()
    fields = data["card_fields"]
    (row,) = data["undecided"]
    assert (row["key"], row["kind"], row["options"]) == (PAIR_KEY, "pair", [RUSTY, SOCIAL])
    card = dict(zip(fields, row["card_rows"][0], strict=True))
    assert card["id"] == pid
    assert card["pair_confidences"] == [0.3, 0.5]
    assert card["runner_up_species"] == RUSTY
    # The fixture's own photos have no guess either.
    no_guess = {row[fields.index("id")] for row in data["unidentified"]["card_rows"]}
    assert blank in no_guess and pid not in no_guess

    page = client.get(
        "/api/highlights/bucket",
        query_string={"scope": "workspace", "view": "cards", "species": PAIR_KEY},
    ).get_json()
    assert [p["id"] for p in page["photos"]] == [pid]

    filtered = client.get("/api/highlights?scope=workspace&view=cards&species=rusty").get_json()
    assert [r["key"] for r in filtered["undecided"]] == [PAIR_KEY]
    assert filtered["unidentified"]["photo_count"] == 0


def test_labeling_a_row_is_one_undo_step_and_keeps_the_right_guess(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    social_first = _photo(db, fid, "a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)])
    rusty_first = _photo(db, fid, "b.jpg", [(RUSTY, 0.6), (SOCIAL, 0.2)])
    client = app.test_client()

    resp = client.post("/api/highlights/relabel", json={
        "photo_ids": [social_first, rusty_first], "species": SOCIAL,
    })

    assert resp.status_code == 200
    assert _keywords(db, social_first) == {SOCIAL}
    assert _keywords(db, rusty_first) == {SOCIAL}
    # The guess that named the chosen species was right, so it is not
    # turned down; the photo whose top guess was the other species loses it.
    assert _status(db, social_first, SOCIAL) == "pending"
    assert _status(db, rusty_first, RUSTY) == "rejected"
    data = _highlights(client, fid)
    assert [b["species"] for b in data["buckets"]] == [SOCIAL]
    assert data["buckets"][0]["photo_count"] == 2
    assert data["undecided"] == []

    undo_last_edit(db)

    assert _keywords(db, social_first) == set()
    assert _keywords(db, rusty_first) == set()
    assert _status(db, rusty_first, RUSTY) == "pending"
    assert list(_rows(_highlights(client, fid))) == [PAIR_KEY]
