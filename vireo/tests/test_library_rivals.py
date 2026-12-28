"""A best photo is not recorded until the library's strongest rivals were compared."""

import pytest
from services import keyword_tagging
from services.library_rivals import CLOSE_DAYS, RANKED_DAYS, uncompared
from services.species_choices import choose_best


@pytest.fixture
def finches(app_and_db):
    """``add(day, score)`` makes one House Finch photo and returns its id."""
    app, db = app_and_db
    folder = db.conn.execute("INSERT INTO folders (path, name, status) VALUES ('/f', 'f', 'ok')").lastrowid
    db.conn.execute("INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)", (db._ws_id(), folder))
    keyword = db.keywords.add("House Finch", is_species=True)

    def add(timestamp, score=0.5, *, flag="none", size=None):
        pid = db.conn.execute(
            "INSERT INTO photos (folder_id, filename, timestamp, quality_score, flag, subject_size, width, height) "
            "VALUES (?, ?, ?, ?, ?, ?, 6000, 4000)",
            (folder, f"{timestamp}.jpg", timestamp, score, flag, size),
        ).lastrowid
        keyword_tagging.tag_photo(db, pid, keyword)
        db.commit()
        return pid

    return app.test_client(), db, add


def _choose(client, **body):
    return client.post("/api/species-best/choose", json={"species": "House Finch", "check_library": True, **body})


def test_a_trip_winner_is_refused_until_the_library_was_compared(finches):
    client, db, add = finches
    beautiful = add("2025-04-01T08:00:00", 0.9, flag="flagged")
    boring, frame = add("2026-12-27T08:00:00", 0.3), add("2026-12-27T08:05:00", 0.2)

    refused = _choose(client, photo_id=boring, over=[frame], reason="best of the trip")

    assert refused.status_code == 409
    data = refused.get_json()
    assert data["code"] == "compare_library_first"
    assert [(p["id"], p["why"]) for p in data["compare_with"]] == [(beautiful, "pick")]
    assert "Nothing was saved" in data["error"] and str(beautiful) in data["error"]
    assert db.species_curation.get_highlights("House Finch") == {}
    assert db.species_choices.notes() == {}

    saved = _choose(client, photo_id=beautiful, over=[boring, frame], reason="red male, clean perch")
    assert saved.status_code == 200
    assert db.species_curation.get_highlights("House Finch")["House Finch"] == [beautiful]


def test_a_trip_scope_does_not_excuse_the_comparison(finches):
    client, _db, add = finches
    other = add("2025-04-01T08:00:00", 0.9)
    trip = add("2026-12-27T08:00:00", 0.3)
    rules = [{"field": "timestamp", "op": "between", "value": ["2026-12-01", "2026-12-31"]}]

    refused = _choose(client, photo_id=trip, rules=rules)

    assert refused.status_code == 409
    assert [p["id"] for p in refused.get_json()["compare_with"]] == [other]
    assert "Leave out folder_id" in refused.get_json()["error"]
    assert _choose(client, photo_id=trip, over=[other]).status_code == 200


def test_the_refusal_names_the_highlights_a_scope_had_covered(finches):
    client, db, add = finches
    other = add("2025-04-01T08:00:00", 0.9)
    earlier, trip = add("2026-12-26T08:00:00", 0.3), add("2026-12-27T08:00:00", 0.3)
    with db.transaction():
        choose_best(db, "House Finch", earlier)
    rules = [{"field": "timestamp", "op": "between", "value": ["2026-12-01", "2026-12-31"]}]

    error = _choose(client, photo_id=trip, rules=rules).get_json()["error"]

    assert f"already chosen over: {earlier}." in error
    assert _choose(client, photo_id=trip, over=[other, earlier]).status_code == 200


def test_a_full_over_list_can_be_sent_in_two_choices(finches, monkeypatch):
    client, db, add = finches
    monkeypatch.setattr("web.species_best.MAX_CHOICE_OVER", 2)
    best = add("2026-12-27T08:00:00", 0.3)
    # Frames of one day: the first leads it, so the others are no rivals. It
    # was sent already, but the first of the two choices still needs it.
    lead, *frames = (add(f"2026-12-26T08:0{i}:00", 0.5 - i / 10) for i in range(3))
    other = add("2025-04-01T08:00:00", 0.9)

    refused = _choose(client, photo_id=best, over=[lead, frames[0]]).get_json()
    assert [p["id"] for p in refused["compare_with"]] == [other]
    assert f"at most 2 ids: send {other}, {lead} first" in refused["error"]
    assert _choose(client, photo_id=best, over=[other, frames[0]]).status_code == 409

    assert _choose(client, photo_id=best, over=[other, lead]).status_code == 200
    assert _choose(client, photo_id=best, over=frames).status_code == 200
    assert {c.worse for c in db.species_choices.comparisons("House Finch")} == {other, lead, *frames}


def test_a_photo_missing_from_the_species_list_is_still_compared(finches):
    client, db, add = finches
    listed = add("2025-04-01T08:00:00", 0.9)
    odd = add("2026-12-27T08:00:00", 0.3)
    # Linked to the finch, sourced from another taxon: eligible, but listed there.
    db.conn.executemany("INSERT INTO taxa (id, inat_id, name, rank) VALUES (?, ?, ?, 'species')",
                        [(801, 9801, "Haemorhous mexicanus"), (802, 9802, "Haemorhous purpureus")])
    db.conn.execute("UPDATE keywords SET taxon_id = 801 WHERE name = 'House Finch'")
    alias = db.keywords.add("Red finch", is_species=True)
    db.conn.execute("UPDATE keywords SET taxon_id = 801, source_taxon_id = 9802 WHERE id = ?", (alias,))
    db.conn.execute("UPDATE photo_keywords SET keyword_id = ? WHERE photo_id = ?", (alias, odd))
    db.commit()

    refused = _choose(client, photo_id=odd)

    assert refused.status_code == 409
    assert [p["id"] for p in refused.get_json()["compare_with"]] == [listed]
    assert _choose(client, photo_id=odd, over=[listed]).status_code == 200


def test_earlier_choices_count_as_compared_and_a_lone_photo_is_free(finches):
    client, db, add = finches
    first = add("2025-04-01T08:00:00")
    assert _choose(client, photo_id=first).status_code == 200

    second = add("2026-04-01T08:00:00")
    with db.transaction():
        choose_best(db, "House Finch", second, over=[first])
    assert uncompared(db, "House Finch", second, []) == []
    assert [p["id"] for p in uncompared(db, "House Finch", first, [])] == [second]


def test_a_chain_through_a_photo_no_longer_tagged_compares_nothing(finches):
    _client, db, add = finches
    first, middle, best = (add(f"{year}-04-01T08:00:00") for year in (2024, 2025, 2026))
    with db.transaction():
        choose_best(db, "House Finch", first)
        choose_best(db, "House Finch", middle, over=[first])
        choose_best(db, "House Finch", best, over=[middle])
    assert uncompared(db, "House Finch", best, []) == []

    # The middle photo keeps its highlight row, but the ranking ignores it.
    keyword_tagging.untag_photo(db, middle, db.keywords.add("House Finch", is_species=True))
    db.commit()

    assert [p["id"] for p in uncompared(db, "House Finch", best, [])] == [first]


def test_choices_made_under_another_name_of_the_species_count(finches):
    _client, db, add = finches
    taxon = db.conn.execute("INSERT INTO taxa (name, rank) VALUES ('Haemorhous mexicanus', 'species')").lastrowid
    scientific = db.keywords.add("Haemorhous mexicanus", is_species=True)
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ? OR name = 'House Finch'", (taxon, scientific))
    first, middle, best = (add(f"{year}-04-01T08:00:00") for year in (2024, 2025, 2026))
    for photo in (first, middle):
        keyword_tagging.tag_photo(db, photo, scientific)
    db.commit()
    assert {p["id"] for p in uncompared(db, "House Finch", best, [])} == {first, middle}

    with db.transaction():
        choose_best(db, "Haemorhous mexicanus", first)
        choose_best(db, "Haemorhous mexicanus", middle, over=[first])
        choose_best(db, "House Finch", best, over=[middle])
    assert uncompared(db, "House Finch", best, []) == []


def test_the_shortlist_is_one_photo_per_day_and_adds_the_closest(finches):
    _client, db, add = finches
    ranked = []
    for day in range(1, RANKED_DAYS + 3):
        ranked.append(add(f"2025-04-{day:02}T08:00:00", 0.95 - day / 50))
        add(f"2025-04-{day:02}T09:00:00", 0.5)
    close = [add(f"2025-06-{day:02}T08:00:00", 0.1, size=0.3 + day / 100) for day in range(1, CLOSE_DAYS + 2)]
    proposed = add("2026-12-27T08:00:00", 0.05)

    rivals = uncompared(db, "House Finch", proposed, [])

    assert [p["id"] for p in rivals] == [*ranked[:RANKED_DAYS], *reversed(close[1:])]
    assert {p["why"] for p in rivals[-CLOSE_DAYS:]} == {"large in the frame"}
    # Whichever photo is proposed, the others are the same comparison.
    again = uncompared(db, "House Finch", ranked[0], [])
    assert {p["id"] for p in again} == {p["id"] for p in rivals} - {ranked[0]}


def test_a_photo_where_the_species_is_not_the_subject_is_no_rival(finches, monkeypatch):
    _client, db, add = finches
    add("2025-04-01T08:00:00", 0.9)
    proposed = add("2026-12-27T08:00:00")
    import services.library_rivals as module

    real = module.ranked_confirmed_species

    def in_frame(*args):
        buckets = real(*args)
        for bucket in buckets.values():
            for photo in bucket["photos"]:
                photo["species_presence"] = "in_frame"
        return buckets

    monkeypatch.setattr(module, "ranked_confirmed_species", in_frame)
    assert uncompared(db, "House Finch", proposed, []) == []
