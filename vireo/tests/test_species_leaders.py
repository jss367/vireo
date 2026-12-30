"""New picks say which species they now lead in place of an older photo."""

import pytest
from services import keyword_tagging
from services.species_choices import choose_best
from test_library_rivals import finches as finches


def _pick(client, *photo_ids, flag="flagged", **body):
    response = client.post("/api/batch/flag", json={
        "photo_ids": list(photo_ids), "flag": flag, "report_leader_changes": True, **body})
    assert response.status_code == 200, response.get_json()
    return response.get_json()


def test_a_pick_that_passes_a_better_unflagged_photo_is_reported(finches):
    client, _db, add = finches
    better, ordinary = add("2025-04-01T08:00:00", 0.9), add("2026-12-27T08:00:00", 0.3)
    change, = _pick(client, ordinary)["leader_changes"]
    assert change["species"] == "House Finch"
    assert (change["before"]["id"], change["before"]["flag"]) == (better, "none")
    assert (change["now"]["id"], change["now"]["flag"]) == (ordinary, "flagged")
    listed = client.get("/api/species-best", query_string={"species": "House Finch"}).get_json()
    assert listed["species"][0]["photos"][0]["id"] == ordinary, "the report must agree with the species list"


def test_a_rejected_photo_turned_into_a_pick_is_reported(finches):
    client, _db, add = finches
    better, restored = add("2025-04-01T08:00:00", 0.9), add("2026-12-27T08:00:00", 0.3, flag="rejected")
    change, = _pick(client, restored)["leader_changes"]
    assert (change["before"]["id"], change["now"]["id"]) == (better, restored)


def test_a_source_linked_keyword_counts_for_the_species_it_ranks_under(finches):
    """An alias whose iNaturalist id disagrees with its local taxon follows the id."""
    client, db, add = finches
    taxa = {}
    for name, inat_id in (("Haemorhous mexicanus", 199840), ("Haemorhous purpureus", 199841)):
        taxa[inat_id] = db.conn.execute(
            "INSERT INTO taxa (name, rank, inat_id) VALUES (?, 'species', ?)", (name, inat_id)).lastrowid
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE name = 'House Finch'", (taxa[199840],))
    purple = db.keywords.add("Purple Finch", is_species=True)
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxa[199841], purple))
    alias = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, is_species, type, taxon_id, source_taxon_id) "
        "VALUES ('purple finch', ?, 1, 'taxonomy', ?, 199841)", (db.keywords.add("Finches"), taxa[199840])).lastrowid
    better, ordinary = add("2025-04-01T08:00:00", 0.9), add("2026-12-27T08:00:00", 0.3)
    db.conn.execute("DELETE FROM photo_keywords WHERE photo_id IN (?, ?)", (better, ordinary))
    keyword_tagging.tag_photo(db, better, purple)
    keyword_tagging.tag_photo(db, ordinary, alias)
    db.commit()
    change, = _pick(client, ordinary)["leader_changes"]
    assert (change["species"], change["before"]["id"], change["now"]["id"]) == ("Purple Finch", better, ordinary)


@pytest.mark.parametrize("picked", ["leaf", "root"])
def test_an_unlinked_spelling_of_the_species_counts(finches, picked):
    client, db, add = finches
    leaf = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, is_species, type) VALUES ('house finch', ?, 1, 'taxonomy')",
        (db.keywords.add("Finches"),)).lastrowid
    better, ordinary = add("2025-04-01T08:00:00", 0.9), add("2026-12-27T08:00:00", 0.3)
    moved = ordinary if picked == "leaf" else better
    db.conn.execute("DELETE FROM photo_keywords WHERE photo_id = ?", (moved,))
    keyword_tagging.tag_photo(db, moved, leaf)
    db.commit()
    change, = _pick(client, ordinary)["leader_changes"]
    assert (change["species"], change["before"]["id"], change["now"]["id"]) == ("House Finch", better, ordinary)


def test_restoring_a_rejected_highlight_reports_the_highlight_it_replaces(finches):
    client, db, add = finches
    first, second = add("2025-04-01T08:00:00", 0.9), add("2026-12-27T08:00:00", 0.3)
    with db.transaction():
        choose_best(db, "House Finch", first)
        choose_best(db, "House Finch", second)
    _pick(client, second, flag="rejected")
    change, = _pick(client, second)["leader_changes"]
    assert (change["before"]["id"], change["before"]["is_highlighted"]) == (first, True)
    assert (change["now"]["id"], change["now"]["is_highlighted"]) == (second, True)


@pytest.mark.parametrize("best_is", ["highlight", "pick", "same photo"])
def test_a_pick_that_changes_no_leader_reports_none(finches, best_is):
    client, db, add = finches
    best = add("2025-04-01T08:00:00", 0.9, flag="flagged" if best_is == "pick" else "none")
    other = add("2026-12-27T08:00:00", 0.3)
    if best_is == "highlight":
        with db.transaction():
            choose_best(db, "House Finch", best)
    assert _pick(client, best if best_is == "same photo" else other)["leader_changes"] == []


def test_only_picks_that_ask_are_measured(finches, monkeypatch):
    from services import species_leaders

    client, _db, add = finches
    photo = add("2025-04-01T08:00:00", 0.9)

    def unexpected(*_args):
        raise AssertionError("leaders were read for a caller that did not ask")

    monkeypatch.setattr(species_leaders, "leaders_of", unexpected)
    assert "leader_changes" not in client.post(
        "/api/batch/flag", json={"photo_ids": [photo], "flag": "flagged"}).get_json()
    assert "leader_changes" not in _pick(client, photo, flag="rejected")


def test_a_first_photo_of_a_species_replaces_nobody(finches):
    client, _db, add = finches
    assert _pick(client, add("2025-04-01T08:00:00", 0.9))["leader_changes"] == []
