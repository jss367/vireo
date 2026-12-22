"""Highlights shows each burst of a species row once before its other photos.

Frames of one burst are near copies, so a row in plain score order can open
with a dozen cards of the same moment. The server puts one photo of each
burst first and the rest of each burst after them, and says how many it
moved.
"""

from highlights_payload import _lead_each_burst
from services import keyword_tagging
from services.species_choices import add_highlight


def _frame(pid, second, *, folder=1, flag="none", presence="subject", highlighted=False):
    timestamp = None if second is None else f"2026-05-01T10:{second // 60:02d}:{second % 60:02d}"
    return {
        "id": pid, "folder_id": folder, "timestamp": timestamp, "flag": flag,
        "species_presence": presence, "is_highlighted": highlighted,
    }


def _order(photos):
    return [p["id"] for p in photos]


def test_one_photo_of_each_burst_comes_before_the_rest():
    # Score order: two frames of one burst, then two of another, then a single.
    photos = [_frame(1, 0), _frame(2, 1), _frame(3, 60), _frame(4, 61), _frame(5, 300)]

    moved = _lead_each_burst(photos)

    assert _order(photos) == [1, 3, 5, 2, 4]
    assert moved == 2
    assert {p["id"]: p["burst_more"] for p in photos} == {1: 1, 3: 1, 5: 0, 2: 0, 4: 0}
    assert [p["id"] for p in photos if p["burst_mate"]] == [2, 4]


def test_the_rest_follow_burst_by_burst_in_the_order_their_bursts_lead():
    photos = [_frame(1, 60), _frame(2, 0), _frame(3, 1), _frame(4, 61), _frame(5, 2), _frame(6, 62)]

    _lead_each_burst(photos)

    # Burst of 1 leads, so its other frames (4, 6) come before the other burst's (3, 5).
    assert _order(photos) == [1, 2, 4, 6, 3, 5]
    assert photos[0]["burst_more"] == 2
    assert photos[1]["burst_more"] == 2


def test_frames_chain_while_each_is_within_eight_seconds_of_the_next():
    photos = [_frame(1, 0), _frame(2, 7), _frame(3, 14), _frame(4, 23)]

    moved = _lead_each_burst(photos)

    # 0, 7 and 14 chain; 23 is nine seconds after 14.
    assert moved == 2
    assert [p["id"] for p in photos if p["burst_mate"]] == [2, 3]
    assert _order(photos) == [1, 4, 2, 3]


def test_photos_in_other_folders_or_without_a_capture_time_are_in_no_burst():
    photos = [_frame(1, 0), _frame(2, 1, folder=2), _frame(3, None), _frame(4, None)]

    assert _lead_each_burst(photos) == 0
    assert _order(photos) == [1, 2, 3, 4]
    assert not any(p["burst_mate"] or p["burst_more"] for p in photos)


def test_a_pick_or_a_highlight_keeps_its_place():
    photos = [
        _frame(1, 0, highlighted=True), _frame(2, 1, flag="flagged"), _frame(3, 2, flag="flagged"),
        _frame(4, 3), _frame(5, 60), _frame(6, 4),
    ]

    moved = _lead_each_burst(photos)

    assert _order(photos) == [1, 2, 3, 5, 4, 6]
    assert moved == 2
    # The burst's first photo carries the count of the ones moved down.
    assert photos[0]["burst_more"] == 2
    assert photos[1]["burst_more"] == photos[2]["burst_more"] == 0


def test_photos_the_species_is_not_the_subject_of_stay_last_and_join_no_burst():
    photos = [
        _frame(1, 0), _frame(2, 1), _frame(3, 60),
        _frame(4, 2, presence="in_frame"), _frame(5, 3, presence="in_frame"),
    ]

    moved = _lead_each_burst(photos)

    assert _order(photos) == [1, 3, 2, 4, 5]
    assert moved == 1
    assert not photos[3]["burst_mate"] and not photos[4]["burst_mate"]


def test_a_pick_of_another_bird_does_not_hold_a_place_in_this_row():
    """A pick counts for the bird the photo is of, so here it is one more
    frame of the burst."""
    photos = [_frame(1, 0), _frame(2, 60), _frame(3, 1, flag="flagged", presence="in_frame")]

    assert _lead_each_burst(photos) == 0
    assert _order(photos) == [1, 2, 3]


def _folder(db, path="/pond"):
    fid = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')", (path, path.strip("/")),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db.require_workspace_id(), fid),
    )
    return fid


def _duck(db, fid, name, second, quality):
    pid = db.conn.execute(
        "INSERT INTO photos (folder_id, filename, timestamp, quality_score, flag) VALUES (?, ?, ?, ?, 'none')",
        (fid, name, f"2026-05-01T10:{second // 60:02d}:{second % 60:02d}", quality),
    ).lastrowid
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Mandarin Duck", is_species=True))
    return pid


def _pond(db):
    """Three frames of one burst, the best of them best of all, and two later
    single photos."""
    fid = _folder(db)
    photos = {
        "burst_best": _duck(db, fid, "a1.jpg", 0, 0.95),
        "burst_second": _duck(db, fid, "a2.jpg", 1, 0.9),
        "burst_third": _duck(db, fid, "a3.jpg", 2, 0.85),
        "later": _duck(db, fid, "b1.jpg", 120, 0.6),
        "last": _duck(db, fid, "c1.jpg", 600, 0.3),
    }
    db.commit()
    return fid, photos


def _cards(client, query="scope=workspace"):
    data = client.get(f"/api/highlights?{query}&view=cards&confidence_threshold=0.5").get_json()
    bucket = data["buckets"][0]
    fields = data["card_fields"]
    return bucket, [dict(zip(fields, row, strict=True)) for row in bucket["card_rows"]]


def test_a_species_row_leads_with_one_photo_of_each_burst(app_and_db):
    app, db = app_and_db
    _fid, photos = _pond(db)

    bucket, cards = _cards(app.test_client())

    assert [c["id"] for c in cards] == [
        photos["burst_best"], photos["later"], photos["last"],
        photos["burst_second"], photos["burst_third"],
    ]
    assert cards[0]["burst_more"] == 2
    assert [c["burst_mate"] for c in cards] == [False, False, False, True, True]
    assert bucket["burst_mate_count"] == 2
    assert bucket["photo_count"] == 5
    assert bucket["best_decision"]["photo_id"] == photos["burst_best"]


def test_a_folder_view_orders_the_row_the_same_way(app_and_db):
    app, db = app_and_db
    fid, photos = _pond(db)

    data = app.test_client().get(f"/api/highlights?folder_id={fid}&confidence_threshold=0.5").get_json()

    bucket = data["buckets"][0]
    assert [p["id"] for p in bucket["photos"]][:3] == [photos["burst_best"], photos["later"], photos["last"]]
    assert bucket["photos"][0]["burst_more"] == 2
    assert bucket["burst_mate_count"] == 2


def test_every_page_of_a_row_carries_the_count_under_the_burst_divider(app_and_db):
    app, db = app_and_db
    fid, photos = _pond(db)
    client = app.test_client()

    stored = client.get(
        "/api/highlights/bucket?scope=workspace&view=cards&species=Mandarin%20Duck"
        "&confidence_threshold=0.5&offset=3&limit=1"
    ).get_json()
    ranked = client.get(
        f"/api/highlights/bucket?folder_id={fid}&species=Mandarin%20Duck"
        "&confidence_threshold=0.5&offset=3&limit=1"
    ).get_json()

    for page in (stored, ranked):
        assert [p["id"] for p in page["photos"]] == [photos["burst_second"]]
        assert page["photos"][0]["burst_mate"] is True
        assert page["burst_mate_count"] == 2


def test_a_highlight_inside_a_burst_is_not_moved_down(app_and_db):
    app, db = app_and_db
    _fid, photos = _pond(db)
    add_highlight(db, "Mandarin Duck", photos["burst_third"])
    db.commit()

    bucket, cards = _cards(app.test_client())

    # The highlight leads and stands for its burst; the burst's two other
    # frames, better scored, are the ones moved down.
    assert [c["id"] for c in cards] == [
        photos["burst_third"], photos["later"], photos["last"],
        photos["burst_best"], photos["burst_second"],
    ]
    assert cards[0]["burst_more"] == 2
    assert bucket["burst_mate_count"] == 2


def test_rejecting_the_photo_that_stands_for_a_burst_puts_the_next_one_there(app_and_db):
    app, db = app_and_db
    _fid, photos = _pond(db)
    client = app.test_client()
    _cards(client)

    db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (photos["burst_best"],))
    db.commit()
    bucket, cards = _cards(client)

    assert [c["id"] for c in cards] == [
        photos["burst_second"], photos["later"], photos["last"], photos["burst_third"],
    ]
    assert cards[0]["burst_more"] == 1
    assert bucket["burst_mate_count"] == 1


def test_highlights_honors_rejection(app_and_db):
    app, db = app_and_db
    c = app.test_client()
    _, ids = _pond(db)
    reject = ids["burst_best"]
    db.conn.execute("UPDATE photos SET flag='rejected', rating=5 WHERE id=?", (reject,))
    db.commit()
    _, classic = _cards(c)
    assert classic[0]["id"] == ids["burst_second"]
    data = c.post(
        "/api/library/resolve", json={"tool": "highlights", "view": {"version": 1, "source": {"kind": "library"}}}
    ).json
    winner = next(g["id"] for g in data["groups"] if g["label"] == "Mandarin Duck")
    assert winner != reject
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='rejected'")
    for extra in ({}, {"rules": [{"field": "photo_ids", "value": list(ids.values())}]}):
        view = {"version": 1, "source": {"kind": "library"}, **extra}
        groups = c.post("/api/library/resolve", json={"tool": "highlights", "view": view}).json
        assert groups["groups"] == [] and groups["card_total"] == 0
        assert c.post("/api/library/resolve", json={"view": view}).json["total"] > 0
