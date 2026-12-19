"""Location picks: the stored decisions, what removes them and who reads them.

A pick says a workspace shows one model's species for a region in place of
another model's higher-scored one, because the nearby-species list holds the
first and not the second (``nearby_species.decide_pick``). These tests hold
three things: every reader that shows one species for a region names the same
one, a pick never survives a change to what it was decided from, and every
place that shows the chosen species says so.
"""

import gzip
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import nearby_species
import pytest
import subjects
from canonical_schema import LOCATION_PICK_POSITION_COLUMNS, location_pick_triggers
from highlights_payload import HighlightsQuery, ranked_highlights, with_undecided_split
from repositories.location_picks import picks_in_force
from services import keyword_tagging, location_picks, species_choices, species_locations
from services.species_locations import Check
from test_species_locations import (
    CELL,
    CORMORANT,
    GULL,
    MAMMAL,
    _locate,
    _predict,
    _rows,
    _run_stage,
    _store,
    _taxa,
)

SICKS = {"taxon_id": 6571, "scientific_name": "Chaetura meridionalis",
         "common_name": "Sick's Swift", "rank": "species", "count": 412}
CHIMNEY = {"taxon_id": 6544, "scientific_name": "Chaetura pelagica",
           "common_name": "Chimney Swift", "rank": "species", "count": 77}
LISTED = (CORMORANT, GULL, SICKS)
SENTENCE = (
    "Shown as Sick's Swift (iNat21, 45%) instead of Chimney Swift (BioCLIP-2.5, 97%), which "
    "scored higher, because iNaturalist's list of species recorded near this photo's location has "
    "Sick's Swift and not Chimney Swift. Vireo chose between two models' guesses and identified "
    "nothing, so check the photo. \u201cLet nearby observations decide between models\u201d "
    "in Settings turns this off."
)


def _swifts(db, photo_id, *, leader=.97, listed=.45):
    """A located region two models disagree on: the higher-scored guess is the unlisted one."""
    _locate(db, photo_id)
    _predict(db, photo_id, "Chimney Swift", "Chaetura pelagica", model="BioCLIP-2.5", score=leader)
    _predict(db, photo_id, "Sick's Swift", "Chaetura meridionalis", model="iNat21", fingerprint="inat",
             score=listed)


@pytest.fixture
def disagreement(app_and_db):
    """One such region, with the list that holds Sick's Swift and not Chimney Swift."""
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _swifts(db, photo_id)
    _store(db, species=LISTED)
    return app, db, photo_id


@pytest.fixture
def picked(disagreement):
    """The same region with its pick decided."""
    app, db, photo_id = disagreement
    assert location_picks.decide(db, [photo_id]) == 1
    return app, db, photo_id


def _picks(db):
    return [dict(row) for row in db.conn.execute("SELECT * FROM location_picks ORDER BY workspace_id, detection_id")]


def _prediction(db, species):
    return db.conn.execute("SELECT * FROM predictions WHERE species = ?", (species,)).fetchone()


def _override(db, **settings):
    db.workspaces.update(db.require_workspace_id(), config_overrides=settings)
    db.commit()


# --- deciding ----------------------------------------------------------------


def test_a_pick_records_both_guesses_and_the_list_it_was_decided_from(picked):
    _app, db, photo_id = picked
    (pick,) = _picks(db)
    chosen, displaced = _prediction(db, "Sick's Swift"), _prediction(db, "Chimney Swift")
    assert {key: pick[key] for key in pick if key != "decided_at"} == {
        "workspace_id": db.require_workspace_id(), "detection_id": chosen["detection_id"],
        "photo_id": photo_id, "prediction_id": chosen["id"], "displaced_prediction_id": displaced["id"],
        "cell": CELL.key, "taxon_group": "birds", "min_score": 0.3,
    }
    assert pick["decided_at"].endswith("+00:00")
    assert db.location_picks.count(db.require_workspace_id()) == 1


def test_deciding_again_replaces_the_photos_picks_and_only_theirs(picked):
    _app, db, photo_id = picked
    other = db.photos.list_page()[1]["id"]
    _swifts(db, other)
    assert location_picks.decide(db, [other]) == 1
    assert len(_picks(db)) == 2
    # The list now holds both species, so the rule decides nothing for either photo.
    _store(db, species=(*LISTED, CHIMNEY))
    assert location_picks.decide(db, [photo_id]) == 0
    assert [pick["photo_id"] for pick in _picks(db)] == [other]


def test_deciding_the_same_pick_again_writes_nothing(picked):
    """A run that changes no decision keeps each pick's date and marks no stored ranking."""
    _app, db, photo_id = picked
    db.conn.execute("UPDATE location_picks SET decided_at = '2020-01-01T00:00:00+00:00'")
    db.commit()
    before = db.conn.total_changes
    assert location_picks.decide(db, [photo_id]) == 1
    assert db.conn.total_changes == before
    assert _picks(db)[0]["decided_at"] == "2020-01-01T00:00:00+00:00"
    # A different floor is a different decision record, so the pick is stored again.
    _override(db, species_location_pick_min_score=0.1)
    assert location_picks.decide(db, [photo_id]) == 1
    (pick,) = _picks(db)
    assert pick["min_score"] == 0.1 and pick["decided_at"] != "2020-01-01T00:00:00+00:00"


@pytest.mark.parametrize("hide", [
    lambda db: db.conn.execute("UPDATE detections SET detector_confidence = 0.05"),
    lambda db: db.conn.execute("UPDATE detections SET subject_verdict = 'not_animal'"),
])
def test_a_region_no_reader_shows_gets_no_pick(disagreement, hide):
    """A region under the detector floor, or one the reviewer rejected, is not decided."""
    _app, db, photo_id = disagreement
    hide(db)
    db.commit()
    assert location_picks.decide(db, [photo_id]) == 0
    assert _picks(db) == []


@pytest.mark.parametrize("change, why", [
    (lambda db, pid: _store(db, species=(CORMORANT, GULL)), "neither species is on the list"),
    (lambda db, pid: _store(db, species=(*LISTED, CHIMNEY)), "both species are on the list"),
    (lambda db, pid: db.conn.execute("DELETE FROM location_checklists"), "no list is stored"),
    (lambda db, pid: db.conn.execute("UPDATE photos SET latitude = NULL, longitude = NULL"), "no position"),
    (lambda db, pid: _predict(db, pid, "Swift sp.", "Chaetura", model="Third", score=.2),
     "a third model's guess cannot be read against the list"),
    (lambda db, pid: _predict(db, pid, "Vaux's Swift", "Chaetura vauxi", model="Third", score=.99,
                              status="accepted"), "the user accepted a prediction of the region"),
    (lambda db, pid: keyword_tagging.tag_photo(db, pid, db.keywords.add("Chimney Swift", is_species=True)),
     "the photo carries a species keyword"),
])
def test_nothing_is_decided_when(disagreement, change, why):
    _app, db, photo_id = disagreement
    change(db, photo_id)
    db.commit()
    assert location_picks.decide(db, [photo_id]) == 0, why
    assert _picks(db) == []


def test_a_near_certain_guess_keeps_its_place_against_a_guess_under_the_floor(app_and_db):
    """99% Chimney Swift is not on the list and 1% Sick's Swift is: the 99% one stays."""
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _swifts(db, photo_id, leader=.99, listed=.01)
    _store(db, species=LISTED)
    assert location_picks.decide(db, [photo_id]) == 0
    assert _picks(db) == []
    assert db.predictions.get_top_for_photo(photo_id)["species"] == "Chimney Swift"
    # Review says the floor is why, and still shows the higher-scored species.
    (comparison,) = {row["evidence"]["location_comparison"]["sentence"] for row in _rows(app)}
    assert comparison.endswith(
        "Sick's Swift's score from iNat21 (1%) is below the 30% that Settings requires before "
        "nearby observations decide between models, so Vireo still shows Chimney Swift. Check the photo."
    )
    assert all("location_pick" not in row["evidence"] for row in _rows(app))
    # The floor is the user's: at 0 the same region is decided.
    _override(db, species_location_pick_min_score=0.0)
    assert location_picks.decide(db, [photo_id]) == 1
    assert _picks(db)[0]["min_score"] == 0.0


def test_a_list_of_another_group_at_the_cell_can_end_a_pick(app_and_db):
    """A third model's guess in another taxon group is part of the decision."""
    _app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    # The third model's label set is not a built-in one, so its group is read from ``taxa``.
    _taxa(db)
    _swifts(db, photo_id)
    _predict(db, photo_id, "Coyote", "Canis latrans", MAMMAL, model="Third", fingerprint="third", score=.2)
    _store(db, species=LISTED)
    _store(db, "mammals", [])
    assert location_picks.decide(db, [photo_id]) == 1
    assert _picks(db)[0]["taxon_group"] == "birds"
    # The mammal list now holds the third guess: two listed species, nothing to tell apart.
    _store(db, "mammals", [{"taxon_id": 42051, "scientific_name": "Canis latrans",
                            "common_name": "Coyote", "rank": "species", "count": 310}])
    assert location_picks.revalidate(db, [Check(CELL, "mammals")]) == 1
    assert _picks(db) == []


def test_a_submission_that_names_no_species_sends_the_highest_scored_guess(picked, tmp_path):
    """A pick's species reaches iNaturalist only when the request names it."""
    import config as cfg
    from PIL import Image

    app, db, photo_id = picked
    assert db.predictions.get_top_for_photo(photo_id)["species"] == "Sick's Swift"
    assert db.predictions.get_top_for_photo(photo_id, location_pick=False)["species"] == "Chimney Swift"
    photo = db.photos.get(photo_id)
    # The fixture's folder is not on disk; a submission reads the file.
    db.conn.execute("UPDATE folders SET path = ? WHERE id = ?", (str(tmp_path), photo["folder_id"]))
    db.commit()
    Image.new("RGB", (100, 100)).save(tmp_path / photo["filename"])
    cfg.save({**cfg.load(), "inat_token": "fake-token"})
    client = app.test_client()
    with patch("inat.submit_observation", return_value=(1, "u")) as submit:
        response = client.post("/api/inat/submit", json={"photo_id": photo_id})
    assert response.status_code == 200, response.get_json()
    assert submit.call_args.kwargs["taxon_name"] == "Chaetura pelagica"
    with patch("inat.submit_observation", return_value=(2, "u")) as submit:
        db.conn.execute("DELETE FROM inat_submissions")
        db.commit()
        client.post("/api/inat/submit", json={"photo_id": photo_id, "taxon_name": "Chaetura meridionalis"})
    assert submit.call_args.kwargs["taxon_name"] == "Chaetura meridionalis"


def test_a_listed_guess_of_another_kind_of_animal_decides_nothing(app_and_db):
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _locate(db, photo_id)
    _predict(db, photo_id, "Chimney Swift", "Chaetura pelagica", score=.97)
    _predict(db, photo_id, "Coyote", "Canis latrans", MAMMAL, model="iNat21", fingerprint="inat", score=.6)
    _store(db, species=LISTED)
    _store(db, "mammals", [{"taxon_id": 42051, "scientific_name": "Canis latrans",
                            "common_name": "Coyote", "rank": "species", "count": 310}])
    assert location_picks.decide(db, [photo_id]) == 0


def test_a_subspecies_is_read_against_its_species(app_and_db):
    """A trinomial guess counts as listed when its species is, and unlisted when it is not."""
    app, db = app_and_db
    first, second = [photo["id"] for photo in db.photos.list_page()[:2]]
    _locate(db, first)
    _predict(db, first, "Chimney Swift", "Chaetura pelagica", score=.9)
    _predict(db, first, "Sick's Swift (southern)", "Chaetura meridionalis meridionalis", model="iNat21",
             fingerprint="inat", score=.5)
    _locate(db, second)
    _predict(db, second, "Chimney Swift (northern)", "Chaetura pelagica pelagica", score=.9)
    _predict(db, second, "Sick's Swift", "Chaetura meridionalis", model="iNat21", fingerprint="inat", score=.5)
    _store(db, species=LISTED)
    assert location_picks.decide(db, [first, second]) == 2
    chosen = {
        row[0] for row in db.conn.execute(
            "SELECT pr.species FROM location_picks lp JOIN predictions pr ON pr.id = lp.prediction_id")
    }
    assert chosen == {"Sick's Swift (southern)", "Sick's Swift"}


def test_only_each_models_newest_label_set_and_unrejected_guesses_are_candidates(disagreement):
    _app, db, photo_id = disagreement
    # An older label set of the second model named a third, listed species.
    _predict(db, photo_id, "Western Gull", "Larus occidentalis", model="iNat21", fingerprint="older", score=.8)
    db.conn.execute(
        "UPDATE predictions SET created_at = '2000-01-01T00:00:00' WHERE labels_fingerprint = 'older'")
    # A rejected guess of a third model is no candidate either.
    _predict(db, photo_id, "Brandt's Cormorant", "Urile penicillatus", model="Third", score=.7, status="rejected")
    db.commit()
    rows = db.location_picks.candidates(db.require_workspace_id(), [photo_id])
    assert [(row["species"], row["classifier_model"], row["settled"]) for row in rows] == [
        ("Chimney Swift", "BioCLIP-2.5", 0), ("Sick's Swift", "iNat21", 0),
    ]
    assert location_picks.decide(db, [photo_id]) == 1


def test_a_region_whose_models_agree_is_not_a_candidate(app_and_db):
    _app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _locate(db, photo_id)
    _predict(db, photo_id, "Sick's Swift", "Chaetura meridionalis", score=.9)
    _predict(db, photo_id, "Sick's Swift", "Chaetura meridionalis", model="iNat21", fingerprint="inat", score=.5)
    assert db.location_picks.candidates(db.require_workspace_id(), [photo_id]) == []


# --- every reader names the same species --------------------------------------


#: The Highlights page asks for 70% unless told otherwise; the chosen guess scores 45%.
PAGE_CONFIDENCE = 0.3


def _highlight_species(db, photo_id, confidence=PAGE_CONFIDENCE):
    """The species rows of Highlights the photo is under, with its card there."""
    query = HighlightsQuery(scope="workspace", confidence_threshold=confidence)
    ranked = ranked_highlights(db, query, include_score_parts=False)
    return {
        bucket["species"]: photo
        for bucket in ranked["buckets"] for photo in bucket["photos"] if photo["id"] == photo_id
    }


def _named(app, db, photo_id):
    """The species each reader that shows one for the region names."""
    client = app.test_client()
    workspace = db.require_workspace_id()
    inspector = client.get(f"/api/photos/{photo_id}/pipeline").get_json()
    (highlights_species,) = _highlight_species(db, photo_id)
    return {
        "top_unrejected_by_detection": db.predictions.top_unrejected_by_detection([photo_id])[photo_id][0]["species"],
        "top_unrejected_by_photo": db.predictions.top_unrejected_by_photo([photo_id])[photo_id]["species"],
        "get_top_for_photo": db.predictions.get_top_for_photo(photo_id)["species"],
        "get_top_for_photo with a floor": db.predictions.get_top_for_photo(photo_id, 0.1)["species"],
        "get_top_per_detection_for_photo": db.predictions.get_top_per_detection_for_photo(photo_id)[0]["species"],
        "highlight subjects": db.species_curation._highlight_subject_predictions(
            workspace, "SELECT ? AS id", (photo_id,))[photo_id][0]["species"],
        "Highlights row": highlights_species,
        "lightbox caption": subjects.payload(db, photo_id)["subjects"][0]["predictions"][0]["species"],
        "iNaturalist prefill": client.get(f"/api/inat/prepare/{photo_id}").get_json()["species"],
        "inspector's Highlights species": inspector["regions"][0]["highlights_species"],
    }


def _all(species):
    return dict.fromkeys((
        "top_unrejected_by_detection", "top_unrejected_by_photo", "get_top_for_photo",
        "get_top_for_photo with a floor", "get_top_per_detection_for_photo", "highlight subjects",
        "Highlights row", "lightbox caption", "iNaturalist prefill", "inspector's Highlights species",
    ), species)


def test_every_reader_names_the_species_the_pick_chose(picked):
    app, db, photo_id = picked
    assert _named(app, db, photo_id) == _all("Sick's Swift")


def test_without_a_pick_every_reader_names_the_highest_scored_species(disagreement):
    app, db, photo_id = disagreement
    assert _named(app, db, photo_id) == _all("Chimney Swift")


@pytest.mark.parametrize("setting", ["species_location_picks", "species_location_checks"])
def test_with_either_setting_off_every_reader_is_back_to_score_order_at_once(picked, setting):
    """No run is needed: the readers ask the settings, and the stored pick is left alone."""
    app, db, photo_id = picked
    _override(db, **{setting: False})
    assert not picks_in_force(db.effective_config())
    assert _named(app, db, photo_id) == _all("Chimney Swift")
    assert len(_picks(db)) == 1
    # Deciding with it off stores nothing and removes nothing.
    assert location_picks.decide(db, [photo_id]) == 0
    assert len(_picks(db)) == 1
    _override(db)
    assert _named(app, db, photo_id) == _all("Sick's Swift")


def test_the_global_setting_turns_picks_off_and_a_workspace_can_turn_them_back_on(picked):
    import config as cfg

    app, db, photo_id = picked
    cfg.save({**cfg.load(), "species_location_picks": False})
    assert _named(app, db, photo_id) == _all("Chimney Swift")
    _override(db, species_location_picks=True)
    assert _named(app, db, photo_id) == _all("Sick's Swift")


def test_a_pick_belongs_to_its_workspace(picked):
    app, db, photo_id = picked
    first = db.require_workspace_id()
    second = db.create_workspace("Second")
    for folder in db.conn.execute("SELECT folder_id FROM workspace_folders WHERE workspace_id = ?", (first,)).fetchall():
        db.conn.execute(
            "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)", (second, folder[0]))
    db.commit()
    db.set_active_workspace(second)
    assert db.predictions.get_top_for_photo(photo_id)["species"] == "Chimney Swift"
    assert db.predictions.top_unrejected_by_photo([photo_id])[photo_id]["species"] == "Chimney Swift"
    db.set_active_workspace(first)
    assert db.predictions.get_top_for_photo(photo_id)["species"] == "Sick's Swift"


def test_a_highlight_under_the_chosen_species_is_eligible_only_while_the_pick_is_in_force(picked):
    _app, db, photo_id = picked
    with db.transaction():
        species_choices.add_highlight(db, "Sick's Swift", photo_id, scope=species_choices.PhotoScope())
    assert db.species_curation.get_highlights(eligible_only=True) == {"Sick's Swift": [photo_id]}
    _override(db, species_location_picks=False)
    assert db.species_curation.get_highlights(eligible_only=True) == {}


def test_the_photos_leading_region_stays_the_one_with_the_highest_score(app_and_db):
    """A pick changes which guess a region is named by, not which region leads the photo."""
    _app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _locate(db, photo_id)
    swift, gull = db.detections.save(photo_id, [
        {"box": {"x": .1, "y": .2, "w": .3, "h": .4}, "confidence": .9, "category": "animal"},
        {"box": {"x": .6, "y": .2, "w": .2, "h": .3}, "confidence": .8, "category": "animal"},
    ], detector_model="test-detector")
    bird = {"kingdom": "Animalia", "class": "Aves"}
    for detection, species, scientific, score, model, fingerprint in (
        (swift, "Chimney Swift", "Chaetura pelagica", .97, "BioCLIP-2.5", "tol"),
        (swift, "Sick's Swift", "Chaetura meridionalis", .45, "iNat21", "inat"),
        (gull, "Western Gull", "Larus occidentalis", .6, "BioCLIP-2.5", "tol"),
    ):
        db.predictions.add(detection, species, score, model, labels_fingerprint=fingerprint,
                           taxonomy={**bird, "scientific_name": scientific})
    db.commit()
    _store(db, species=LISTED)
    assert location_picks.decide(db, [photo_id]) == 1
    # The swift region leads on its 97% guess, and is named by the pick.
    assert db.predictions.get_top_for_photo(photo_id)["species"] == "Sick's Swift"
    assert [row["species"] for row in db.predictions.get_top_per_detection_for_photo(photo_id)] == [
        "Sick's Swift", "Western Gull",
    ]
    # A prediction stored for the other region leaves this region's pick alone.
    db.predictions.add(gull, "Glaucous-winged Gull", .2, "iNat21", labels_fingerprint="inat")
    db.commit()
    assert [pick["detection_id"] for pick in _picks(db)] == [swift]


# --- what the user is told ----------------------------------------------------


def test_each_reader_returns_what_the_pick_displaced(picked):
    _app, db, photo_id = picked
    displaced = {"displaced_species": "Chimney Swift", "displaced_confidence": 0.97, "displaced_model": "BioCLIP-2.5"}
    for row in (
        db.predictions.top_unrejected_by_detection([photo_id])[photo_id][0],
        db.predictions.top_unrejected_by_photo([photo_id])[photo_id],
        db.predictions.get_top_for_photo(photo_id),
        db.predictions.get_top_per_detection_for_photo(photo_id)[0],
    ):
        assert {key: row[key] for key in displaced} == displaced
        assert location_picks.row_sentence(row) == SENTENCE
    (subject,) = db.species_curation._highlight_subject_predictions(
        db.require_workspace_id(), "SELECT ? AS id", (photo_id,))[photo_id]
    assert subject["location_pick"] == {"model": "iNat21", **displaced}


def test_a_row_no_pick_chose_has_no_sentence(disagreement):
    _app, db, photo_id = disagreement
    row = db.predictions.get_top_for_photo(photo_id)
    assert row["displaced_species"] is None and location_picks.row_sentence(row) is None
    assert location_picks.row_sentence(None) is None


def test_the_highlights_card_says_the_species_was_chosen_by_location(picked):
    app, db, photo_id = picked
    (card,) = _highlight_species(db, photo_id).values()
    assert card["location_pick"] == SENTENCE
    assert (card["predicted_species"], card["predicted_confidence"]) == ("Sick's Swift", 0.45)
    page = app.test_client().get(
        f"/api/highlights?scope=workspace&confidence_threshold={PAGE_CONFIDENCE}").get_json()
    (bucket,) = [b for b in page["buckets"] if b["species"] == "Sick's Swift"]
    assert bucket["photos"][0]["location_pick"] == SENTENCE
    # The species' best-photo decision says why this photo is under it.
    assert bucket["best_decision"]["location_pick"] == SENTENCE


def test_a_pick_under_the_pages_confidence_is_a_low_confidence_guess_that_says_why(picked):
    """The photo is ranked by the chosen guess's own score: at the page's 70% it
    leaves the species rows, and its card there still says what happened."""
    _app, db, photo_id = picked
    ranked = with_undecided_split(
        ranked_highlights(db, HighlightsQuery(scope="workspace"), include_score_parts=False))
    assert ranked["buckets"] == []
    (row,) = ranked["undecided"]
    (card,) = row["photos"]
    assert (row["key"], card["id"], card["predicted_species"]) == ("__low_confidence__", photo_id, "Sick's Swift")
    assert card["location_pick"] == SENTENCE
    # The page reads the stored ranking, whose compact rows carry the sentence.
    page_url = "/api/highlights?scope=workspace&view=cards&limit_per_bucket=20"
    page = _app.test_client().get(page_url).get_json()
    (stored,) = page["undecided"]
    cards = [dict(zip(page["card_fields"], values, strict=True)) for values in stored["card_rows"]]
    assert [(c["id"], c["location_pick"]) for c in cards] == [(photo_id, SENTENCE)]
    # With picks off the same photo is back in the higher-scored species' row,
    # and the stored ranking follows without a run.
    _override(db, species_location_picks=False)
    assert list(_highlight_species(db, photo_id, confidence=0.7)) == ["Chimney Swift"]
    page = _app.test_client().get(page_url).get_json()
    assert [b["species"] for b in page["buckets"]] == ["Chimney Swift"] and page["undecided"] == []


def test_a_card_under_the_highest_scored_species_carries_no_sentence(disagreement):
    _app, db, photo_id = disagreement
    (card,) = _highlight_species(db, photo_id).values()
    assert card["location_pick"] is None


def test_the_lightbox_caption_leads_with_the_pick_and_says_so(picked):
    _app, db, photo_id = picked
    (subject,) = subjects.payload(db, photo_id)["subjects"]
    assert [(p["species"], p.get("location_pick")) for p in subject["predictions"]] == [
        ("Sick's Swift", SENTENCE), ("Chimney Swift", None),
    ]
    # A panel floor that hides the chosen guess leaves the list as it was.
    _override(db, classifier_confidence=0.5)
    (subject,) = subjects.payload(db, photo_id)["subjects"]
    assert [p["species"] for p in subject["predictions"]] == ["Chimney Swift"]
    assert "location_pick" not in subject["predictions"][0]


def test_the_inaturalist_prefill_names_the_pick_and_says_why(picked):
    app, _db, photo_id = picked
    prepared = app.test_client().get(f"/api/inat/prepare/{photo_id}").get_json()
    assert (prepared["species"], prepared["scientific_name"]) == ("Sick's Swift", "Chaetura meridionalis")
    assert prepared["location_pick"] == SENTENCE
    (option,) = prepared["species_options"]
    assert (option["species"], option["primary"], option["location_pick"]) == ("Sick's Swift", True, SENTENCE)


def test_the_inaturalist_prefill_says_nothing_without_a_pick(disagreement):
    app, _db, photo_id = disagreement
    prepared = app.test_client().get(f"/api/inat/prepare/{photo_id}").get_json()
    assert (prepared["species"], prepared["location_pick"]) == ("Chimney Swift", None)
    assert prepared["species_options"][0]["location_pick"] is None


def test_the_inspector_row_keeps_the_best_label_and_says_why_highlights_differs(picked):
    app, _db, photo_id = picked
    (region,) = app.test_client().get(f"/api/photos/{photo_id}/pipeline").get_json()["regions"]
    assert (region["top_species"], region["highlights_species"]) == ("Chimney Swift", "Sick's Swift")
    assert region["location_pick"] == SENTENCE


def test_review_says_what_the_pick_did_on_both_predictions(picked):
    app, _db, _photo_id = picked
    rows = {row["species"]: row["evidence"] for row in _rows(app)}
    assert set(rows) == {"Chimney Swift", "Sick's Swift"}
    for species, role in (("Sick's Swift", "chosen"), ("Chimney Swift", "displaced")):
        pick = rows[species]["location_pick"]
        assert (pick["role"], pick["label"], pick["explanation"]) == (role, "By location", SENTENCE)
        assert pick["chosen"] == {"species": "Sick's Swift", "model": "iNat21", "relative_score": 0.45}
        assert pick["displaced"] == {"species": "Chimney Swift", "model": "BioCLIP-2.5", "relative_score": 0.97}
        sentence = rows[species]["location_comparison"]["sentence"]
        assert sentence.endswith(
            "Because of that, Highlights, the lightbox caption and the iNaturalist prefill name this "
            "subject Sick's Swift instead of Chimney Swift. Check the photo."
        )
        assert nearby_species.NOT_A_VERDICT not in sentence


def test_review_calls_the_comparison_context_until_a_run_decides(disagreement):
    """The rule would choose, but nothing is stored yet: Review claims nothing about Highlights."""
    app, _db, _photo_id = disagreement
    for row in _rows(app):
        assert row["evidence"]["location_comparison"]["sentence"].endswith(nearby_species.NOT_A_VERDICT)
        assert "location_pick" not in row["evidence"]


def test_review_says_nothing_of_a_stored_pick_with_the_setting_off(picked):
    app, db, _photo_id = picked
    _override(db, species_location_picks=False)
    for row in _rows(app):
        assert row["evidence"]["location_comparison"]["sentence"].endswith(nearby_species.NOT_A_VERDICT)
        assert "location_pick" not in row["evidence"]


def test_species_evidence_for_assistants_carries_the_pick(picked):
    app, _db, photo_id = picked
    response = app.test_client().post("/api/photos/species-evidence", json={"photo_ids": [photo_id]})
    (subject,) = response.get_json()["photos"][0]["subjects"]
    picks = {p["species"]: p["evidence"]["location_pick"]["role"] for p in subject["predictions"]}
    assert picks == {"Sick's Swift": "chosen", "Chimney Swift": "displaced"}


# --- a pick never outlives what it was decided from -----------------------------


def _review(db, species, status):
    db.conn.execute(
        "INSERT OR REPLACE INTO prediction_review (prediction_id, workspace_id, status) VALUES (?, ?, ?)",
        (_prediction(db, species)["id"], db.require_workspace_id(), status),
    )


def _tag(db, photo_id, name, **keyword):
    keyword_id = db.keywords.add(name, **keyword)
    db.conn.execute("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)", (photo_id, keyword_id))
    return keyword_id


def _place(db, photo_id, coordinates=(10.0, 20.0)):
    """Tag the photo with a location keyword, with coordinates or without."""
    keyword_id = db.keywords.add("The Marsh", kw_type="location")
    if coordinates:
        db.conn.execute("UPDATE keywords SET latitude = ?, longitude = ? WHERE id = ?", (*coordinates, keyword_id))
    db.conn.execute("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)", (photo_id, keyword_id))
    return keyword_id


def _reviewed_gps(db, photo_id, latitude=10.0):
    db.conn.execute(
        "INSERT INTO reviewed_gps (photo_id, latitude, longitude, evidence) VALUES (?, ?, 20.0, '{}')",
        (photo_id, latitude),
    )


def _restore_pick(db, photo_id):
    chosen, displaced = _prediction(db, "Sick's Swift"), _prediction(db, "Chimney Swift")
    db.conn.execute(
        """INSERT OR REPLACE INTO location_picks
               (workspace_id, detection_id, photo_id, prediction_id, displaced_prediction_id,
                cell, taxon_group, min_score, decided_at)
           VALUES (?, ?, ?, ?, ?, ?, 'birds', 0.3, '2026-01-01T00:00:00+00:00')""",
        (db.require_workspace_id(), chosen["detection_id"], photo_id, chosen["id"], displaced["id"], CELL.key),
    )


def _third_guess(db, photo_id):
    _predict(db, photo_id, "Vaux's Swift", "Chaetura vauxi", model="Third", fingerprint="third", score=.1)


#: ``name: (setup, write)`` for every trigger of ``location_pick_triggers``. The
#: test drops every other trigger, runs ``setup``, puts the pick back, and then
#: ``write`` alone must remove it. No write here deletes a row the pick names,
#: which would remove it through its foreign keys.
WRITES = {
    "predictions_insert": (None, _third_guess),
    "predictions_delete": (_third_guess, lambda db, pid: db.conn.execute(
        "DELETE FROM predictions WHERE species = 'Vaux''s Swift'")),
    "predictions_update": (None, lambda db, pid: db.conn.execute(
        "UPDATE predictions SET confidence = 0.2 WHERE species = 'Chimney Swift'")),
    "prediction_review_insert": (None, lambda db, pid: _review(db, "Chimney Swift", "rejected")),
    "prediction_review_update": (
        lambda db, pid: _review(db, "Chimney Swift", "rejected"),
        lambda db, pid: db.conn.execute("UPDATE prediction_review SET status = 'pending' WHERE status = 'rejected'"),
    ),
    "prediction_review_delete": (
        lambda db, pid: _review(db, "Chimney Swift", "rejected"),
        lambda db, pid: db.conn.execute("DELETE FROM prediction_review WHERE status = 'rejected'"),
    ),
    "photos_update": (None, lambda db, pid: db.conn.execute(
        "UPDATE photos SET latitude = 10.0 WHERE id = ?", (pid,))),
    "reviewed_gps_insert": (None, _reviewed_gps),
    "reviewed_gps_update": (_reviewed_gps, lambda db, pid: db.conn.execute(
        "UPDATE reviewed_gps SET latitude = 11.0 WHERE photo_id = ?", (pid,))),
    "reviewed_gps_delete": (_reviewed_gps, lambda db, pid: db.conn.execute(
        "DELETE FROM reviewed_gps WHERE photo_id = ?", (pid,))),
    "photo_keywords_insert": (None, lambda db, pid: _place(db, pid)),
    "photo_keywords_update": (_place, lambda db, pid: db.conn.execute(
        "UPDATE photo_keywords SET source = 'import' WHERE photo_id = ?", (pid,))),
    "photo_keywords_delete": (_place, lambda db, pid: db.conn.execute(
        "DELETE FROM photo_keywords WHERE photo_id = ?", (pid,))),
    "keywords_update": (_place, lambda db, pid: db.conn.execute(
        "UPDATE keywords SET latitude = 11.0 WHERE name = 'The Marsh'")),
}


def test_every_trigger_is_declared_once_created_and_tested(picked):
    _app, db, _photo_id = picked
    declared = [name for name, _sql in location_pick_triggers()]
    assert len(declared) == len(set(declared))
    assert {name.removeprefix("trg_location_picks_") for name in declared} == set(WRITES)
    present = {row[0] for row in db.conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'")}
    assert set(declared) <= present


@pytest.mark.parametrize("name", sorted(WRITES))
def test_a_write_to_what_a_pick_was_decided_from_removes_it(picked, name):
    _app, db, photo_id = picked
    for other, _sql in location_pick_triggers():
        if other != f"trg_location_picks_{name}":
            db.conn.execute(f"DROP TRIGGER {other}")
    setup, write = WRITES[name]
    if setup is not None:
        setup(db, photo_id)
    _restore_pick(db, photo_id)
    assert len(_picks(db)) == 1
    write(db, photo_id)
    db.commit()
    assert _picks(db) == [], name


@pytest.mark.parametrize("write", [
    # A keyword that is neither a place with coordinates nor a species.
    lambda db, pid: _tag(db, pid, "Backlit"),
    lambda db, pid: db.conn.execute("DELETE FROM photo_keywords WHERE keyword_id = ?", (_tag(db, pid, "Backlit"),)),
    lambda db, pid: _place(db, pid, coordinates=None),
    lambda db, pid: db.conn.execute("UPDATE keywords SET name = 'Wetland' WHERE id = ?", (_tag(db, pid, "Backlit"),)),
    # The same values written again.
    lambda db, pid: db.conn.execute("UPDATE photos SET latitude = latitude, longitude = longitude"),
    lambda db, pid: db.conn.execute("UPDATE predictions SET confidence = confidence, species = species"),
    # Columns no pick is decided from.
    lambda db, pid: db.conn.execute("UPDATE photos SET rating = 4, flag = 'flagged', quality_score = 0.5"),
    lambda db, pid: db.conn.execute("UPDATE predictions SET category = 'match'"),
    # A status that neither settles the region nor removes a candidate.
    lambda db, pid: _review(db, "Chimney Swift", "alternative"),
    # Another photo's position, and a prediction of another photo's region.
    lambda db, pid: db.conn.execute("UPDATE photos SET latitude = 1.0 WHERE id != ?", (pid,)),
    lambda db, pid: _predict(db, db.photos.list_page()[1]["id"], "Western Gull", "Larus occidentalis"),
])
def test_an_unrelated_write_keeps_the_pick(picked, write):
    _app, db, photo_id = picked
    write(db, photo_id)
    db.commit()
    assert len(_picks(db)) == 1


@pytest.mark.parametrize("statement", [
    "DELETE FROM detections", "DELETE FROM predictions WHERE species = 'Sick''s Swift'",
    "DELETE FROM workspaces WHERE id = (SELECT workspace_id FROM location_picks)",
])
def test_a_pick_goes_with_the_rows_it_names(picked, statement):
    _app, db, _photo_id = picked
    if "workspaces" in statement:
        db.set_active_workspace(db.create_workspace("Elsewhere"))
    db.conn.execute(statement)
    db.commit()
    assert _picks(db) == []


def test_tagging_the_photo_with_a_species_removes_its_pick(picked):
    """The user's own identification settles the photo, whichever species it names."""
    app, db, photo_id = picked
    keyword_tagging.tag_photo(db, photo_id, db.keywords.add("Chimney Swift", is_species=True))
    db.commit()
    assert _picks(db) == []
    (card,) = _highlight_species(db, photo_id).values()
    assert (card["species"], card["location_pick"]) == ("Chimney Swift", None)


def test_accepting_or_rejecting_through_the_api_removes_the_pick(picked):
    app, db, photo_id = picked
    displaced = _prediction(db, "Chimney Swift")["id"]
    assert app.test_client().post(f"/api/predictions/{displaced}/reject").status_code == 200
    assert _picks(db) == []
    # The rejected guess is no candidate, so the next run decides nothing.
    assert location_picks.decide(db, [photo_id]) == 0


def test_the_columns_a_position_is_read_from_are_the_ones_the_triggers_watch(picked):
    """Record what ``effective_coordinates`` and ``get_effective`` read, and require
    a pick trigger on each table and column, so a new source of a photo's position
    cannot leave a stored pick decided from an old one."""
    _app, db, photo_id = picked
    _place(db, photo_id)
    _reviewed_gps(db, photo_id)
    reads: dict[str, set[str]] = {}

    def record(action, table, column, _database, _source):
        if action == sqlite3.SQLITE_READ:
            reads.setdefault(table, set()).add(column)
        return sqlite3.SQLITE_OK

    db.conn.set_authorizer(record)
    try:
        db.locations.effective_coordinates([photo_id])
        db.locations.get_effective([photo_id], verify_workspace=False)
    finally:
        db.conn.set_authorizer(None)
    # Read to name or describe the position, never to decide where it is.
    described = {
        "photos": {"id"}, "keywords": {"id", "name", "place_id"},
        "reviewed_gps": {"evidence"}, "json_each": {"value", "key"},
    }
    unwatched = {}
    for table, columns in reads.items():
        missing = columns - set(LOCATION_PICK_POSITION_COLUMNS.get(table, ())) - described.get(table, set())
        if missing:
            unwatched[table] = sorted(missing)
    assert not unwatched, (
        "A photo's position is read from these, but no trigger removes a location pick when they "
        f"change. Add them to canonical_schema.LOCATION_PICK_POSITION_COLUMNS: {unwatched}"
    )
    assert {"photos", "reviewed_gps", "photo_keywords", "keywords"} <= set(reads)
    # And every watched position column has a trigger that names it.
    triggers = "\n".join(sql for _name, sql in location_pick_triggers())
    for table in LOCATION_PICK_POSITION_COLUMNS:
        assert f" ON {table}" in triggers


# --- a list fetched again ------------------------------------------------------


def test_a_refreshed_list_that_no_longer_supports_a_pick_removes_it_in_every_workspace(picked):
    _app, db, photo_id = picked
    first = db.require_workspace_id()
    second = db.create_workspace("Second")
    db.set_active_workspace(second)
    _restore_pick(db, photo_id)
    db.commit()
    db.set_active_workspace(first)
    assert {pick["workspace_id"] for pick in _picks(db)} == {first, second}
    check = Check(CELL, "birds")
    # The same answer again: both picks stand.
    assert location_picks.revalidate(db, [check]) == 0
    # A list of another group, or of another place, touches neither.
    _store(db, "mammals", [])
    assert location_picks.revalidate(db, [Check(CELL, "mammals")]) == 0
    # iNaturalist now lists Chimney Swift there too: the lists cannot tell them apart.
    _store(db, species=(*LISTED, CHIMNEY))
    assert location_picks.revalidate(db, [check]) == 2
    assert _picks(db) == []


def test_revalidating_reads_a_pick_at_the_floor_it_was_decided_under(picked):
    _app, db, _photo_id = picked
    _override(db, species_location_pick_min_score=0.9)
    # The floor in Settings is for the next decision; a refreshed list alone removes nothing.
    assert location_picks.revalidate(db, [Check(CELL, "birds")]) == 0
    assert len(_picks(db)) == 1


# --- the Process stage and the classify job -------------------------------------


@pytest.fixture
def outing(disagreement, monkeypatch):
    """The region in a collection, with iNaturalist answering from a canned list."""
    _app, db, photo_id = disagreement
    db.conn.execute("DELETE FROM location_checklists")
    collection = db.collections.add("Everything", "[]")
    db.commit()
    lists = {"birds": list(LISTED)}
    monkeypatch.setattr(
        species_locations, "fetch_species_near",
        lambda latitude, longitude, radius_km, group, *, pause_seconds=0: list(lists[group]),
    )
    return db, photo_id, collection, lists


def test_the_stage_fetches_the_list_then_decides_and_says_how_many(outing):
    db, photo_id, collection, _lists = outing
    run, final = _run_stage(db, collection_id=collection)
    result = run.result["stages"]["location_checks"]
    assert (result["checked"], result["location_picks"], result["location_picks_withdrawn"]) == (1, 1, 0)
    assert final["summary"] == (
        "1 location checked with iNaturalist (3 species listed); "
        "nearby observations decided between models for 1 subject"
    )
    assert [pick["photo_id"] for pick in _picks(db)] == [photo_id]
    # Nothing owed the second time: the stage still decides, from the stored list.
    db.conn.execute("DELETE FROM location_picks")
    db.commit()
    run, final = _run_stage(db, collection_id=collection)
    assert run.result["stages"]["location_checks"]["location_picks"] == 1
    assert final["summary"].endswith("nearby observations decided between models for 1 subject")


def test_the_stage_withdraws_picks_a_refreshed_list_no_longer_supports(outing):
    db, photo_id, collection, lists = outing
    _run_stage(db, collection_id=collection)
    assert len(_picks(db)) == 1
    lists["birds"].append(CHIMNEY)
    db.conn.execute("UPDATE location_checklists SET fetched_at = '2020-01-01T00:00:00+00:00'")
    db.commit()
    run, final = _run_stage(db, collection_id=collection)
    result = run.result["stages"]["location_checks"]
    assert (result["location_picks"], result["location_picks_withdrawn"]) == (0, 1)
    assert final["summary"] == "1 location checked with iNaturalist (4 species listed)"
    assert _picks(db) == []


def test_a_cancelled_stage_still_withdraws_picks_its_refreshed_list_no_longer_supports(outing, monkeypatch):
    db, photo_id, collection, lists = outing
    _run_stage(db, collection_id=collection)
    assert len(_picks(db)) == 1
    # A second list is owed, so the run can be cancelled between the two.
    other = next(photo["id"] for photo in db.photos.list_page() if photo["id"] != photo_id)
    _locate(db, other)
    _predict(db, other, "Coyote", "Canis latrans", MAMMAL, model="iNat21")
    lists["birds"].append(CHIMNEY)
    db.conn.execute("UPDATE location_checklists SET fetched_at = '2020-01-01T00:00:00+00:00'")
    db.commit()
    calls = []

    def fetch(latitude, longitude, radius_km, group, *, pause_seconds=0):
        calls.append(group)
        return list(lists[group])

    monkeypatch.setattr(species_locations, "fetch_species_near", fetch)
    run, final = _run_stage(db, collection_id=collection, cancel_after=1, calls=calls)
    assert calls == ["birds"]
    result = run.result["stages"]["location_checks"]
    assert (result["location_picks"], result["location_picks_withdrawn"]) == (0, 1)
    assert final["summary"].startswith("Cancelled (")
    # The stored list holds both swifts now, and no pick says it tells them apart.
    assert _picks(db) == []


def test_a_run_cancelled_during_its_last_request_decides_no_new_pick(outing, monkeypatch):
    db, _photo_id, collection, lists = outing
    calls = []

    def fetch(latitude, longitude, radius_km, group, *, pause_seconds=0):
        calls.append(group)
        return list(lists[group])

    monkeypatch.setattr(species_locations, "fetch_species_near", fetch)
    # The cancel arrives while the only list is being fetched, so no later
    # list is left for the fetch loop to notice it at.
    run, _final = _run_stage(db, collection_id=collection, cancel_after=1, calls=calls)
    assert calls == ["birds"]
    assert run.result["stages"]["location_checks"]["location_picks"] == 0
    assert _picks(db) == []


def test_deciding_holds_the_writer_lock_from_its_read_to_its_write(disagreement, monkeypatch):
    _app, db, photo_id = disagreement
    seen = []
    read = location_picks._regions

    def reading(*args, **kwargs):
        seen.append(db.in_transaction)
        return read(*args, **kwargs)

    monkeypatch.setattr(location_picks, "_regions", reading)
    assert location_picks.decide(db, [photo_id]) == 1
    # A change committed between the read and the write would delete no pick,
    # and the one decided from the older values would be stored after it.
    assert seen == [True]


def test_the_stage_decides_nothing_with_picks_off_and_leaves_stored_picks_alone(outing):
    db, photo_id, collection, _lists = outing
    _run_stage(db, collection_id=collection)
    _override(db, species_location_picks=False)
    run, final = _run_stage(db, collection_id=collection)
    assert run.result["stages"]["location_checks"]["location_picks"] == 0
    assert "decided" not in final["summary"]
    assert len(_picks(db)) == 1


def test_the_stage_with_the_checks_off_sends_nothing_and_touches_no_pick(outing):
    db, photo_id, collection, _lists = outing
    _run_stage(db, collection_id=collection)
    _override(db, species_location_checks=False)
    run, final = _run_stage(db, collection_id=collection)
    assert final["summary"].startswith("Skipped: species location checks are off")
    assert len(_picks(db)) == 1


def _classify_run(db, photo_ids, *, cancelled=False):
    runner = MagicMock()
    runner.is_cancelled.return_value = cancelled
    classify = SimpleNamespace(
        photos=[{"id": photo_id} for photo_id in photo_ids], total=len(photo_ids), db=db)
    return classify, {"id": "job-1", "errors": []}, runner


def test_the_classify_job_decides_its_photos_picks_again(disagreement):
    """Storing a prediction removes its region's pick, so the job that stored it decides again."""
    from classify_job.run import _with_location_picks

    _app, db, photo_id = disagreement
    classify, job, runner = _classify_run(db, [photo_id])
    assert _with_location_picks(classify, job, runner, {"predictions_stored": 2}) == {
        "predictions_stored": 2, "location_picks": 1,
    }
    assert len(_picks(db)) == 1 and job["errors"] == []


def test_a_cancelled_or_empty_classify_job_decides_nothing(disagreement):
    from classify_job.run import _with_location_picks

    _app, db, photo_id = disagreement
    assert _with_location_picks(*_classify_run(db, [photo_id], cancelled=True), {}) == {}
    assert _with_location_picks(*_classify_run(db, []), {}) == {}
    assert _picks(db) == []


def test_a_classify_job_that_cannot_store_picks_says_so(disagreement, monkeypatch):
    from classify_job import run

    _app, db, photo_id = disagreement

    def locked(*_args):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(run.location_picks, "decide", locked)
    classify, job, runner = _classify_run(db, [photo_id])
    assert run._with_location_picks(classify, job, runner, {"predictions_stored": 2}) == {"predictions_stored": 2}
    (error,) = job["errors"]
    assert error == (
        "Location picks were not decided (database is locked); Highlights shows each subject's "
        "highest-scored species until a Process run decides them."
    )


# --- the catalog ------------------------------------------------------------------


def test_a_catalog_from_an_older_release_gets_the_table_and_every_trigger(tmp_path, monkeypatch):
    """``create_tables`` runs before the migrations, so the triggers wait for
    the migration that adds the picks."""
    import config as cfg
    import schema

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    fixtures = Path(__file__).parent / "fixtures" / "release_catalogs"
    oldest = min(
        fixtures.glob("v*.db.gz"),
        key=lambda path: tuple(int(part) for part in path.name[1:-len(".db.gz")].split(".")),
    )
    db_path = tmp_path / "vireo.db"
    with gzip.open(oldest, "rb") as src, open(db_path, "wb") as dst:
        shutil.copyfileobj(src, dst)
    schema.ensure_schema(str(db_path))
    with closing(sqlite3.connect(db_path)) as conn:
        present = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'")}
        columns = {row[1] for row in conn.execute("PRAGMA table_info(location_picks)")}
    assert {name for name, _sql in location_pick_triggers()} <= present
    assert {"workspace_id", "detection_id", "prediction_id", "displaced_prediction_id", "min_score"} <= columns
    # The stored Highlights ranking watches the picks.
    assert {name for name in present if "location_picks" in name and "highlight_ranking" in name}


def test_the_settings_are_declared_for_both_scopes_and_part_of_a_described_run():
    import config as cfg
    from config_schema import SCHEMA
    from services import process_runs

    picks, floor = SCHEMA["species_location_picks"], SCHEMA["species_location_pick_min_score"]
    assert cfg.DEFAULTS["species_location_picks"] is True
    assert cfg.DEFAULTS["species_location_pick_min_score"] == 0.3
    assert (picks["type"], picks["scope"], picks["category"]) == ("bool", "both", "Behavior")
    assert picks["label"] == "Let nearby observations decide between models"
    assert (floor["type"], floor["scope"], floor["min"], floor["max"], floor["step"]) == ("float", "both", 0.0, 1.0, 0.05)
    # Both decide what a run stores, so a described run covers them.
    assert not {"species_location_picks", "species_location_pick_min_score"} & process_runs.NOT_STAGE_SETTINGS
    # The checks' description no longer says a list never reorders anything.
    assert "reorders" not in SCHEMA["species_location_checks"]["desc"]
    assert "Let nearby observations decide between models" in SCHEMA["species_location_checks"]["desc"]
