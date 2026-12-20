"""The rows under Highlights' species rows.

A photo no species row takes joins a pair's row when the second guess
scores at least 10% and the two guesses together reach the page's confidence.
One click labels the whole row. Other guesses below the threshold join the
low-confidence row, a photo whose guess comes from a region that opens no
species row at any confidence joins the set-aside row, and only a photo with
no guess stays unidentified.
"""

import pytest
from highlights_payload import collect_highlight_buckets, split_undecided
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


def test_a_sum_that_meets_the_threshold_is_not_lost_to_rounding():
    """0.6 + 0.3 is 0.8999999999999999 in floating point."""
    subject = _subject(SOCIAL, 0.6, RUSTY, 0.3)
    assert undecided_pair([subject], None, 0.9) == ((SOCIAL, 0.6), (RUSTY, 0.3))
    assert undecided_pair([subject], None, 0.91) is None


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


def _split(*subjects, threshold=0.7):
    """The rows one photo with these subjects lands in."""
    row = {"id": 1, "filename": "a.jpg", "quality_score": 0.8, "subject_predictions": list(subjects)}
    _buckets, unidentified = collect_highlight_buckets([row], threshold)
    sections, no_guess = split_undecided(unidentified)
    return [(s["kind"], s["photos"][0]["guess_set_aside"]) for s in sections], no_guess["photos"]


def test_a_guess_only_its_confidence_keeps_out_is_low_confidence():
    assert _split(_subject(SOCIAL, 0.5, subject_rank=1)) == ([("low_confidence", None)], [])


def test_a_pair_requires_at_least_ten_percent_for_the_second_guess():
    # All three sums clear 70%, even the one with a negligible alternative.
    assert _split(_subject(SOCIAL, 0.61, RUSTY, 0.10)) == ([("pair", None)], [])
    assert _split(_subject(SOCIAL, 0.61, RUSTY, 0.0999)) == ([("low_confidence", None)], [])
    assert _split(_subject("Palm Tanager", 0.699, "Pink-necked Green-Pigeon", 0.0022)) == (
        [("low_confidence", None)], []
    )


def test_a_background_like_guess_is_set_aside_however_sure_it_is():
    """Lowering the confidence slider never gives this guess a species row,
    so it is not listed as a guess under the slider."""
    background = _subject(
        SOCIAL, 0.99, subject_rank=1, detector_confidence=0.31,
        max_match_score=0.4179, background_score=0.4113, score_kind="cosine",
    )
    assert _split(background) == ([("set_aside", "background")], [])
    assert _split(background, threshold=0.1) == ([("set_aside", "background")], [])


def test_a_guess_from_a_region_beside_the_unnamed_subject_is_set_aside():
    """The photo's main region has no guess; a weak second region and the
    whole frame cannot speak for it."""
    weak = _subject(SOCIAL, 0.9, subject_rank=2, detector_confidence=0.3)
    assert _split(weak) == ([("set_aside", "below_floor")], [])
    strip = _subject(SOCIAL, 0.9, subject_rank=2, detector_confidence=0.9, box_w=0.2, box_h=1.0)
    assert _split(strip) == ([("set_aside", "spans_frame")], [])
    whole = _subject(SOCIAL, 0.9, subject_rank=2, detector_model="full-image")
    assert _split(whole) == ([("set_aside", "whole_frame_unused")], [])
    # The region beside it is still why, even when the frame scored like background.
    scenery = _subject(
        SOCIAL, 0.9, subject_rank=2, detector_model="full-image",
        max_match_score=0.4179, background_score=0.4113, score_kind="cosine",
    )
    assert _split(scenery) == ([("set_aside", "whole_frame_unused")], [])
    alone = dict(scenery, subject_rank=1)
    assert _split(alone) == ([("set_aside", "background")], [])


def _set_aside_photo(db, fid, name):
    strip = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, quality_score, flag) VALUES (?, ?, 0.8, 'none')",
        (fid, name),
    ).lastrowid
    # The whole frame's guess, beside a detected region Vireo has no guess for.
    db.detections.save(
        strip, [{"box": {"x": 0.2, "y": 0.2, "w": 0.3, "h": 0.3}, "confidence": 0.9, "category": "animal"}],
        detector_model="MDV6",
    )
    whole = db.detections.save(
        strip, [{"box": {"x": 0, "y": 0, "w": 1, "h": 1}, "confidence": 0, "category": "animal"}],
        detector_model="full-image",
    )[0]
    db.predictions.add(whole, "Hoatzin", 0.95, "m")
    db.commit()
    return strip


def test_the_rows_run_pairs_then_low_confidence_then_set_aside(app_and_db):
    app, db = app_and_db
    fid = _folder(db)
    _photo(db, fid, "a.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)])
    _photo(db, fid, "b.jpg", [("Limpkin", 0.4)])
    strip = _set_aside_photo(db, fid, "c.jpg")
    client = app.test_client()

    data = _highlights(client, fid)

    assert [row["kind"] for row in data["undecided"]] == ["pair", "low_confidence", "set_aside"]
    set_aside = data["undecided"][2]
    assert [p["id"] for p in set_aside["photos"]] == [strip]
    assert set_aside["photos"][0]["guess_set_aside"] == "whole_frame_unused"
    # The slider cannot move it into a species row or the low-confidence row.
    lowered = _highlights(client, fid, "&confidence_threshold=0.1")
    assert sorted(b["species"] for b in lowered["buckets"]) == ["Limpkin", SOCIAL]
    assert [row["kind"] for row in lowered["undecided"]] == ["set_aside"]
    page = client.get(
        "/api/highlights/bucket", query_string={"folder_id": fid, "section": "__set_aside__"},
    ).get_json()
    assert [p["id"] for p in page["photos"]] == [strip]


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


@pytest.mark.parametrize("workspace", [False, True])
def test_species_search_matches_words_in_one_name(app_and_db, workspace):
    app, db = app_and_db
    fid = _folder(db)
    name = "Black-crowned Night Heron"
    _photo(db, fid, "a.jpg", [(name, 0.9)])
    _photo(db, fid, "b.jpg", [(name, 0.5), ("Limpkin", 0.3)])
    _photo(db, fid, "c.jpg", [("Blackbird", 0.5), ("Great Blue Heron", 0.3)])
    scope = {"scope": "workspace", "view": "cards"} if workspace else {"folder_id": fid}
    data = app.test_client().get("/api/highlights", query_string={
        **scope, "species": "heron black", "species_whole_word": 1,
    }).get_json()
    assert [b["species"] for b in data["buckets"]] == [name]
    assert len(data["undecided"]) == 1
    assert name in data["undecided"][0]["options"]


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
            "folder_id": fid, "section": PAIR_KEY, "offset": 1, "limit": 1,
        },
    ).get_json()
    assert [p["id"] for p in page["photos"]] == [pair_ids[1]]
    assert page["photo_count"] == 3
    assert page["has_more"] is True
    # The row's header numbers cover the whole row, not the page.
    assert page["avg_confidence"] == pytest.approx(0.8)

    rest = client.get(
        "/api/highlights/bucket",
        query_string={"folder_id": fid, "species": "__unidentified__"},
    ).get_json()
    assert [p["id"] for p in rest["photos"]] == [blank]

    missing = client.get(
        "/api/highlights/bucket",
        query_string={"folder_id": fid, "section": "__pair__:Limpkin|Sora"},
    )
    assert missing.status_code == 404
    unknown = client.get(
        "/api/highlights/bucket", query_string={"folder_id": fid, "section": SOCIAL},
    )
    assert unknown.status_code == 400


@pytest.mark.parametrize("workspace_cards", [False, True])
def test_a_species_named_like_a_row_key_keeps_its_own_row(app_and_db, workspace_cards):
    """A row under the species rows is asked for as ``section``, so a species
    whose name is that row's key is still reached by ``species``."""
    app, db = app_and_db
    fid = _folder(db)
    named = _photo(db, fid, "named.jpg", [("__low_confidence__", 0.9)])
    weak = _photo(db, fid, "weak.jpg", [("Limpkin", 0.4)])
    client = app.test_client()
    scope = {"scope": "workspace", "view": "cards"} if workspace_cards else {"folder_id": fid}

    def page(**row):
        return client.get("/api/highlights/bucket", query_string={**scope, **row}).get_json()

    assert [p["id"] for p in page(species="__low_confidence__")["photos"]] == [named]
    low = page(section="__low_confidence__")
    assert weak in [p["id"] for p in low["photos"]]
    assert named not in [p["id"] for p in low["photos"]]
    assert low["single_guess_count"] == low["photo_count"]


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
        query_string={"scope": "workspace", "view": "cards", "section": PAIR_KEY},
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


@pytest.mark.parametrize("workspace", [False, True])
def test_bursts_are_grouped_within_each_unidentified_row_before_paging(app_and_db, workspace):
    app, db = app_and_db
    fid = _folder(db)
    # Keep the fixture's existing photos out of the workspace's no-guess row.
    db.conn.execute("UPDATE photos SET flag = 'rejected'")
    # All four rows share capture times. Each needs its own lead, and the
    # later single photo must come before the second frame of that row.
    expected = {PAIR_KEY: [], "__low_confidence__": [], "__set_aside__": [], "__unidentified__": []}
    for second, quality in [(0, 0.95), (1, 0.8), (30, 0.3)]:
        ids = {
            PAIR_KEY: _photo(db, fid, f"pair{second}.jpg", [(SOCIAL, 0.5), (RUSTY, 0.3)]),
            "__low_confidence__": _photo(db, fid, f"weak{second}.jpg", [("Limpkin", 0.4)]),
            "__set_aside__": _set_aside_photo(db, fid, f"aside{second}.jpg"),
            "__unidentified__": _photo(db, fid, f"blank{second}.jpg"),
        }
        for key, pid in ids.items():
            expected[key].append(pid)
            db.conn.execute(
                "UPDATE photos SET timestamp = ?, quality_score = ? WHERE id = ?",
                (f"2024-03-10T08:00:{second:02d}", quality, pid),
            )
    db.commit()
    client = app.test_client()
    params = {"scope": "workspace", "view": "cards"} if workspace else {"folder_id": fid}
    data = client.get("/api/highlights", query_string={**params, "limit_per_bucket": 2}).get_json()
    rows = {**_rows(data), "__unidentified__": data["unidentified"]}
    for key, (lead, mate, later) in expected.items():
        row = rows[key]
        cards = ([dict(zip(data["card_fields"], r, strict=True)) for r in row["card_rows"]]
                 if workspace else row["photos"])
        assert [p["id"] for p in cards] == [lead, later]
        assert cards[0]["burst_more"] == 1
        assert row["photo_count"] == 3 and row["has_more"]
        assert row["burst_mate_count"] == 1
        page = client.get("/api/highlights/bucket", query_string={
            **params, "section": key, "offset": 2, "limit": 1,
        }).get_json()
        assert [p["id"] for p in page["photos"]] == [mate]
        assert page["photos"][0]["burst_mate"]
        assert page["burst_mate_count"] == 1
        assert not page["has_more"]
