"""Nearby-species checks: the fetch, the stored lists, the Process stage and what Review reads."""

import json
import sqlite3
import threading
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import labels
import pytest
import schema
from canonical_schema import SCHEMA_VERSION
from db import Database
from location_cells import cell_for
from services import photo_ingest, species_locations
from services.species_locations import Check

SAN_DIEGO = (32.7157, -117.1611)
CELL = cell_for(*SAN_DIEGO)
BIRD = {"kingdom": "Animalia", "class": "Aves"}
MAMMAL = {"kingdom": "Animalia", "class": "Mammalia"}
CORMORANT = {"taxon_id": 1289550, "scientific_name": "Urile penicillatus",
             "common_name": "Brandt's Cormorant", "rank": "species", "count": 2311}
GULL = {"taxon_id": 4364, "scientific_name": "Larus occidentalis",
        "common_name": "Western Gull", "rank": "species", "count": 9876}
COYOTE = {"taxon_id": 42051, "scientific_name": "Canis latrans",
          "common_name": "Coyote", "rank": "species", "count": 310}


def _result(entry):
    return {"count": entry["count"], "taxon": {
        "id": entry["taxon_id"], "name": entry["scientific_name"],
        "preferred_common_name": entry["common_name"], "rank": entry["rank"],
    }}


def _response(payload):
    response = MagicMock()
    response.__enter__.return_value.read.return_value = json.dumps(payload).encode()
    return response


def _locate(db, photo_id, position=SAN_DIEGO):
    db.conn.execute("UPDATE photos SET latitude = ?, longitude = ? WHERE id = ?", (*position, photo_id))
    db.commit()


def _predict(db, photo_id, species, scientific, kind=BIRD, model="BioCLIP-2.5", fingerprint="tol", **taxonomy):
    """One detection with one prediction a fixed model head named."""
    existing = db.conn.execute("SELECT id FROM detections WHERE photo_id = ?", (photo_id,)).fetchone()
    detection = existing["id"] if existing else db.detections.save(photo_id, [{
        "box": {"x": .1, "y": .2, "w": .3, "h": .4}, "confidence": .9, "category": "animal",
    }], detector_model="test-detector")[0]
    db.predictions.add(
        detection, species, .9, model, labels_fingerprint=fingerprint,
        taxonomy={**kind, "scientific_name": scientific, **taxonomy},
    )
    db.commit()


def _classless(db, photo_id, species, scientific=None, taxon_id=None, **how):
    """A prediction stored with no class and no kingdom, with or without a source taxon."""
    _predict(db, photo_id, species, scientific, kind={}, **how)
    db.conn.execute("UPDATE predictions SET source_taxon_id = ? WHERE species = ?", (taxon_id, species))
    db.commit()


def _taxa(db):
    """A small ``taxa`` tree: birds, a mammal, a spider, a butterfly and a genus name two kingdoms share."""
    def add(inat_id, name, rank, parent=None, common=None, kingdom="Animalia"):
        db.taxa.upsert_taxon(inat_id, name, rank, kingdom, common)
        local_id = db.taxa.local_id_for_inat_id(inat_id)
        if parent is not None:
            db.taxa.set_parent(local_id, parent)
        return local_id

    birds = add(3, "Aves", "class")
    add(6930, "Anas platyrhynchos", "species", add(6924, "Anas", "genus", birds), "Mallard")
    add(CORMORANT["taxon_id"], "Urile penicillatus", "species", add(1289549, "Urile", "genus", birds),
        "Brandt's Cormorant")
    add(COYOTE["taxon_id"], "Canis latrans", "species", add(40151, "Mammalia", "class"), "Coyote")
    add(900100, "Latrodectus hesperus", "species", add(47119, "Arachnida", "class"), "Western Black Widow")
    insects = add(47158, "Insecta", "class")
    add(48662, "Danaus plexippus", "species", insects, "Monarch")
    add(48508, "Pieris", "genus", insects)
    add(51870, "Pieris", "genus", add(47126, "Plantae", "kingdom", kingdom="Plantae"), kingdom="Plantae")
    db.commit()


def _store(db, group="birds", species=(CORMORANT, GULL), cell=CELL, age_days=0):
    fetched = (datetime.now(UTC) - timedelta(days=age_days)).isoformat(timespec="seconds")
    db.location_checklists.store(
        cell.key, group, latitude=cell.latitude, longitude=cell.longitude, radius_km=50,
        species=list(species), fetched_at=fetched,
    )
    db.commit()
    return fetched


def _geography(app, **params):
    response = app.test_client().get("/api/predictions", query_string={"evidence": "1", **params})
    assert response.status_code == 200
    return {row["species"]: row["evidence"]["geography"] for row in response.get_json()["predictions"]}


@pytest.fixture
def cormorant(app_and_db):
    """A located photo predicted as Brandt's Cormorant under the tree-of-life name."""
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _locate(db, photo_id)
    _predict(db, photo_id, "Brandt's Cormorant", "Phalacrocorax penicillatus")
    return app, db, photo_id


@pytest.fixture
def answers(monkeypatch):
    """Replace the request with canned lists; ``calls`` records what was asked."""
    calls = []
    lists = {"birds": [CORMORANT, GULL], "mammals": [COYOTE], "insects": [], "plants": []}

    def fetch(latitude, longitude, radius_km, group, *, pause_seconds=0):
        calls.append((latitude, longitude, radius_km, group))
        answer = lists[group]
        if isinstance(answer, Exception):
            raise answer
        return list(answer)

    monkeypatch.setattr(species_locations, "fetch_species_near", fetch)
    return calls, lists


# --- the request -----------------------------------------------------------


def test_fetch_pages_through_a_research_grade_query_around_the_point(monkeypatch):
    monkeypatch.setattr(labels, "SPECIES_COUNTS_PER_PAGE", 2)
    pages = [
        {"total_results": 3, "results": [_result(CORMORANT), _result(GULL)]},
        {"total_results": 3, "results": [_result({**COYOTE, "common_name": None})]},
    ]
    with patch("labels.urllib.request.urlopen", side_effect=[_response(p) for p in pages]) as request:
        species = labels.fetch_species_near(32.75, -117.25, 50, "birds")
    assert species[:2] == [CORMORANT, GULL]
    assert species[2] == {**COYOTE, "common_name": ""}
    urls = [call.args[0].full_url for call in request.call_args_list]
    assert urls == [
        "https://api.inaturalist.org/v1/observations/species_counts?"
        f"lat=32.75&lng=-117.25&radius=50&taxon_id=3&per_page=2&page={page}&quality_grade=research"
        for page in (1, 2)
    ]


def test_a_failed_page_fails_the_whole_fetch(monkeypatch):
    monkeypatch.setattr(labels, "SPECIES_COUNTS_PER_PAGE", 1)
    monkeypatch.setattr("time.sleep", lambda _seconds: None)
    first = _response({"total_results": 2, "results": [_result(CORMORANT)]})
    with patch("labels.urllib.request.urlopen", side_effect=[first, *[OSError("offline")] * 3]) as request, \
            pytest.raises(labels.SpeciesCountsUnavailable, match="page 2 of Birds"):
        labels.fetch_species_near(32.75, -117.25, 50, "birds")
    assert request.call_count == 4  # one good page, then three attempts at the next


def test_an_empty_answer_is_a_list_and_a_malformed_one_is_a_failure(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda _seconds: None)

    def fetch(*payloads):
        with patch("labels.urllib.request.urlopen", side_effect=[_response(p) for p in payloads]):
            return labels.fetch_species_near(32.75, -117.25, 50, "birds")

    assert fetch({"total_results": 0, "results": []}) == []
    for malformed in (
        [{"error": "Unprocessable", "status": 422}],
        [{"results": [_result(CORMORANT)]}],
        [["not", "an", "object"]],
        # The total says more species exist than the pages delivered.
        [{"total_results": 700, "results": [_result(CORMORANT)] * 500}, {"total_results": 700, "results": []}],
        [{"total_results": 1, "results": [{"count": 3, "taxon": {"name": "No id"}}]}],
        [{"total_results": 1, "results": [{"taxon": {"id": 5, "name": "No count"}}]}],
    ):
        with pytest.raises(labels.SpeciesCountsUnavailable):
            fetch(*malformed)


def test_the_place_fetch_keeps_its_lenient_and_strict_behaviors(monkeypatch):
    """The shared pager must not change what a species list download does."""
    monkeypatch.setattr("time.sleep", lambda _seconds: None)
    page = _response({"total_results": 900, "results": [_result(CORMORANT)] * 500})
    with patch("labels.urllib.request.urlopen", side_effect=[page, *[OSError("offline")] * 3]) as request:
        partial = labels.fetch_species_list(14, ["birds"])
    assert list(partial) == ["Brandt's Cormorant"]
    assert "place_id=14&taxon_id=3&per_page=500&page=1&quality_grade=research" in request.call_args_list[0].args[0].full_url
    page = _response({"total_results": 900, "results": [_result(CORMORANT)] * 500})
    with patch("labels.urllib.request.urlopen", side_effect=[page, *[OSError("offline")] * 3]), \
            pytest.raises(RuntimeError, match="Could not fetch page 2 of Birds species from iNaturalist"):
        labels.fetch_species_list(14, ["birds"], strict=True)


# --- the stored lists ------------------------------------------------------


def test_a_failed_request_never_reads_as_an_empty_list(db):
    lists = db.location_checklists
    asked = {"latitude": CELL.latitude, "longitude": CELL.longitude, "radius_km": 50}
    lists.record_failure(CELL.key, "birds", error="offline", attempted_at="2026-12-01T00:00:00+00:00", **asked)
    state = lists.states([CELL.key])[CELL.key, "birds"]
    assert state["fetched_at"] is None and state["error"] == "offline"
    assert lists.species(CELL.key, "birds") is None

    lists.store(CELL.key, "birds", species=[], fetched_at="2026-12-02T00:00:00+00:00", **asked)
    state = lists.states([CELL.key])[CELL.key, "birds"]
    assert (state["fetched_at"], state["error"], state["species_count"]) == ("2026-12-02T00:00:00+00:00", None, 0)
    assert lists.species(CELL.key, "birds") == []

    # A later failure keeps the answer it could not replace.
    lists.store(CELL.key, "birds", species=[CORMORANT], fetched_at="2026-12-03T00:00:00+00:00", **asked)
    lists.record_failure(CELL.key, "birds", error="timeout", attempted_at="2026-12-04T00:00:00+00:00", **asked)
    state = lists.states([CELL.key, "0.5d50km:0:0"])[CELL.key, "birds"]
    assert (state["fetched_at"], state["attempted_at"], state["error"]) == (
        "2026-12-03T00:00:00+00:00", "2026-12-04T00:00:00+00:00", "timeout")
    assert lists.species(CELL.key, "birds") == [CORMORANT]
    assert lists.species(CELL.key, "mammals") is None


def test_migration_63_adds_the_table_and_is_a_noop_when_it_exists(tmp_path):
    path = str(tmp_path / "previous.db")
    with Database(path) as db:
        _store(db)
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA user_version=62")
        schema._apply_pending(conn)
        assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert conn.execute("SELECT COUNT(*) FROM location_checklists").fetchone()[0] == 1
        conn.execute("DROP TABLE location_checklists")
        conn.execute("PRAGMA user_version=62")
        schema._apply_pending(conn)
        assert conn.execute("SELECT COUNT(*) FROM location_checklists").fetchone()[0] == 0


# --- what a set of photos needs --------------------------------------------


def test_survey_names_the_lists_the_photos_call_for(app_and_db):
    _app, db = app_and_db
    first, second, third = [photo["id"] for photo in db.photos.list_page()]
    _locate(db, first)
    _predict(db, first, "Brandt's Cormorant", "Urile penicillatus")
    _predict(db, first, "Coyote", "Canis latrans", MAMMAL)
    # Located by its location keyword alone, in the same cell.
    keyword = db.keywords.add("La Jolla Cove", kw_type="location")
    db.conn.execute("UPDATE keywords SET latitude = 32.85, longitude = -117.27 WHERE id = ?", (keyword,))
    db.conn.execute("INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)", (second, keyword))
    _predict(db, second, "Western Gull", "Larus occidentalis")
    _predict(db, third, "Western Gull", "Larus occidentalis")  # no location
    db.commit()

    found = species_locations.survey(db, [first, second, third])
    assert (found.photos, found.no_location, found.locations) == (3, 1, 1)
    assert found.checks == found.owed == (Check(CELL, "birds"), Check(CELL, "mammals"))

    _store(db, "birds")
    _store(db, "mammals", [COYOTE], age_days=species_locations.MAX_AGE_DAYS + 1)
    found = species_locations.survey(db, [first, second, third])
    assert found.owed == (Check(CELL, "mammals"),)  # the fresh list is kept, the old one fetched again
    assert species_locations.survey(db, [third]).checks == ()
    assert species_locations.survey(db, []) == species_locations.Survey()


def test_a_prediction_in_no_group_calls_for_no_list(app_and_db):
    _app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    _locate(db, photo_id)
    _predict(db, photo_id, "Black Widow", "Latrodectus hesperus", {"kingdom": "Animalia", "class": "Arachnida"})
    found = species_locations.survey(db, [photo_id])
    assert (found.photos, found.no_location, found.checks) == (1, 0, ())


def test_prediction_kinds_group_the_photos_by_what_decides_a_group(app_and_db):
    _app, db = app_and_db
    first, second, third = [photo["id"] for photo in db.photos.list_page()]
    for photo_id in (first, second):
        _predict(db, photo_id, "Western Gull", "Larus occidentalis")
    _classless(db, second, "Coyote", "Canis latrans", taxon_id=42051, fingerprint="custom-list")
    gull = ("Western Gull", "Larus occidentalis", None, "tol", "BioCLIP-2.5", "Aves", "Animalia")
    coyote = ("Coyote", "Canis latrans", 42051, "custom-list", "BioCLIP-2.5", None, None)
    assert db.location_checklists.prediction_kinds([first, second, third, 424242]) == {
        gull: {first, second}, coyote: {second},
    }
    assert db.location_checklists.prediction_kinds([third]) == {}


def test_a_prediction_stored_without_a_class_is_placed_by_its_taxon(app_and_db, answers):
    """Its list is fetched and it reads against that list, like a row that stored its class."""
    app, db = app_and_db
    calls, _lists = answers
    photo_id = db.photos.list_page()[0]["id"]
    _locate(db, photo_id)
    _taxa(db)
    _classless(db, photo_id, "Brandt's Cormorant", "Urile penicillatus", taxon_id=1289550,
               fingerprint="custom-list")

    found = species_locations.survey(db, [photo_id])
    assert found.checks == found.owed == (Check(CELL, "birds"),)
    before = _geography(app)["Brandt's Cormorant"]
    assert (before["reason"], before["taxon_group"]) == ("not_checked", "birds")

    species_locations.run_checks(db, found.owed, should_stop=lambda: False, on_progress=lambda *_: None)
    assert [call[3] for call in calls] == ["birds"]
    after = _geography(app)["Brandt's Cormorant"]
    assert (after["state"], after["matched_by"], after["observation_count"]) == ("recorded_nearby", "taxon_id", 2311)


#: ``(label, how it is stored, the group it belongs in, the reason when in none)``.
#: "classless" rows store no class or kingdom; "custom" rows have no source
#: taxon, so their stored names are a guess from the label text.
MIXED = [
    ("Western Gull", {"scientific": "Larus occidentalis"}, "birds", None),
    ("Coyote", {"scientific": "Canis latrans", "kind": MAMMAL, "model": "iNat21"}, "mammals", None),
    ("Black Widow", {"scientific": "Latrodectus hesperus", "kind": {"kingdom": "Animalia", "class": "Arachnida"}},
     None, "group_unsupported"),
    ("Coast Live Oak", {"scientific": "Quercus agrifolia", "kind": {"kingdom": "Plantae"}}, "plants", None),
    ("Cormorant by taxon id", {"classless": True, "scientific": "Urile penicillatus", "taxon_id": 1289550,
                               "fingerprint": "custom-list"}, "birds", None),
    ("Coyote by name", {"classless": True, "scientific": "Canis latrans"}, "mammals", None),
    ("Cormorant by older name", {"classless": True, "scientific": "Phalacrocorax penicillatus"}, "birds", None),
    ("Mallard hybrid", {"classless": True, "scientific": "Anas platyrhynchos × rubripes"}, "birds", None),
    ("Coyote subspecies", {"classless": True, "scientific": "Canis latrans ochropus"}, "mammals", None),
    ("Monarch under another id", {"classless": True, "scientific": "Danaus plexippus", "taxon_id": 999999,
                                  "fingerprint": "custom-list"}, "insects", None),
    ("Spider by taxon id", {"classless": True, "scientific": "Latrodectus hesperus", "taxon_id": 900100,
                            "fingerprint": "custom-list"}, None, "group_unsupported"),
    ("Shrub or butterfly", {"classless": True, "scientific": "Pieris"}, None, "group_unknown"),
    ("Not in the catalog's taxa", {"classless": True, "scientific": "Nemo nusquam"}, None, "group_unknown"),
    # A custom label whose stored ranks belong to another taxon: the label's own taxon decides.
    ("Mallard", {"scientific": "Larus occidentalis", "fingerprint": "custom-list"}, "birds", None),
    ("Monarch", {"scientific": "Larus occidentalis", "fingerprint": "custom-list"}, "insects", None),
    ("Mystery Warbler", {"scientific": "Setophaga petechia", "fingerprint": "custom-list"}, None, "group_unknown"),
]


@pytest.fixture
def mixed(app_and_db):
    """One photo per ``MIXED`` row, each in its own grid cell."""
    app, db = app_and_db
    _taxa(db)
    folder_id = db.photos.get(db.photos.list_page()[0]["id"])["folder_id"]
    cells = {}
    for index, (label, how, _group, _reason) in enumerate(MIXED):
        how = dict(how)
        photo_id = photo_ingest.add_photo(
            db, folder_id=folder_id, filename=f"mixed-{index}.jpg", extension=".jpg",
            file_size=10, file_mtime=1.0,
        )
        position = (10.25 + index, 20.25)
        _locate(db, photo_id, position)
        cells[label] = cell_for(*position)
        scientific = how.pop("scientific")
        if how.pop("classless", False):
            _classless(db, photo_id, label, scientific, how.pop("taxon_id", None), **how)
        else:
            _predict(db, photo_id, label, scientific, **how)
    return app, db, cells


def test_the_survey_and_the_page_place_every_prediction_in_the_same_group(mixed, answers):
    """A page never names a group the Process run would not fetch, row by row."""
    app, db, cells = mixed
    photo_ids = [photo["id"] for photo in db.photos.list_page(per_page=100)]
    statements = []
    db.conn.set_trace_callback(statements.append)
    try:
        found = species_locations.survey(db, photo_ids)
    finally:
        db.conn.set_trace_callback(None)
    assert len([s for s in statements if "WITH RECURSIVE" in s]) == 1  # one lineage read, not one a row

    surveyed = {(check.cell, check.group) for check in found.checks}
    assert surveyed == {(cells[label], group) for label, _how, group, _reason in MIXED if group}
    states = _geography(app, per_page=100)
    for label, _how, group, reason in MIXED:
        assert states[label].get("taxon_group") == group, label
        assert states[label]["reason"] == (reason if group is None else "not_checked"), label
        assert ((cells[label], states[label].get("taxon_group")) in surveyed) == (group is not None), label

    # The run fetches what the survey named, and then no row is still waiting for a list.
    species_locations.run_checks(db, found.owed, should_stop=lambda: False, on_progress=lambda *_: None)
    states = _geography(app, per_page=100)
    for label, _how, group, _reason in MIXED:
        assert states[label].get("reason") not in ("not_checked", "group_not_checked", "fetch_failed"), label
        assert states[label].get("taxon_group") == group, label
    assert states["Cormorant by older name"]["state"] == "recorded_nearby"
    assert states["Coyote subspecies"]["matched_by"] == "species"
    assert states["Monarch"]["state"] == "not_recorded_nearby"
    hybrid = states["Mallard hybrid"]
    assert (hybrid["state"], hybrid["reason"]) == ("unknown", "rank_not_listed")
    assert "is a hybrid" in hybrid["explanation"]
    assert "could not tell which kind" in states["Shrub or butterfly"]["explanation"]
    assert "none of those groups (class Arachnida)" in states["Spider by taxon id"]["explanation"]


def test_a_page_reads_its_lineages_in_one_statement(mixed):
    from services.prediction_evidence import attach_prediction_evidence

    _app, db, _cells = mixed
    rows = [dict(row) for row in db.predictions.get_rows()]
    statements = []
    db.conn.set_trace_callback(statements.append)
    try:
        attach_prediction_evidence(db, rows, db.effective_config())
    finally:
        db.conn.set_trace_callback(None)
    assert len(rows) == len(MIXED)
    assert len([s for s in statements if "WITH RECURSIVE" in s]) == 1


# --- fetching what is owed -------------------------------------------------


def test_run_checks_stores_each_answer_and_records_each_failure(db, answers):
    calls, lists = answers
    lists["mammals"] = labels.SpeciesCountsUnavailable("Could not fetch page 1 of Mammals species from iNaturalist")
    other = cell_for(40.7, -74.1)
    owed = (Check(CELL, "birds"), Check(CELL, "mammals"), Check(other, "birds"))
    progress = []
    outcome = species_locations.run_checks(
        db, owed, should_stop=lambda: False, on_progress=lambda *step: progress.append(step),
    )
    assert calls == [(32.75, -117.25, 50, "birds"), (32.75, -117.25, 50, "mammals"), (40.75, -74.25, 50, "birds")]
    assert progress == [(1, 3), (2, 3), (3, 3)]
    assert (outcome.checked, outcome.failed, outcome.not_tried) == ([owed[0], owed[2]], [owed[1]], [])
    # The cell with a failed list is not a checked location; the other is.
    assert (outcome.locations, outcome.locations_checked, outcome.locations_not_checked) == (2, 1, 1)
    assert outcome.species == 4 and "page 1 of Mammals" in outcome.last_error
    states = db.location_checklists.states([CELL.key, other.key])
    assert states[CELL.key, "birds"]["species_count"] == 2
    assert states[CELL.key, "mammals"]["fetched_at"] is None
    assert "page 1 of Mammals" in states[CELL.key, "mammals"]["error"]
    assert db.location_checklists.species(other.key, "birds") == [CORMORANT, GULL]


def test_run_checks_stops_asking_when_iNaturalist_keeps_failing(db, answers):
    calls, lists = answers
    lists["birds"] = labels.SpeciesCountsUnavailable("offline")
    owed = tuple(Check(cell_for(lat, 10), "birds") for lat in (1, 2, 3, 4))
    outcome = species_locations.run_checks(db, owed, should_stop=lambda: False, on_progress=lambda *_: None)
    assert len(calls) == species_locations.STOP_AFTER_FAILURES == 2
    assert (len(outcome.failed), len(outcome.not_tried), outcome.cancelled) == (2, 2, False)
    assert outcome.locations_not_checked == 4
    # A list that was never asked for has no row, so it is still owed and reads "not checked".
    assert len(db.location_checklists.states([check.cell.key for check in owed])) == 2


def test_run_checks_stops_at_a_cancel_without_asking_again(db, answers):
    calls, _lists = answers
    owed = (Check(CELL, "birds"), Check(CELL, "mammals"))
    outcome = species_locations.run_checks(
        db, owed, should_stop=lambda: bool(calls), on_progress=lambda *_: None,
    )
    assert len(calls) == 1 and outcome.cancelled
    assert (outcome.checked, outcome.not_tried, outcome.failed) == ([owed[0]], [owed[1]], [])


# --- the Process stage -----------------------------------------------------


def _stage_run(db, *, abort=False, collection_id=None, exclude=None, cancel_after=None, calls=()):
    """A PipelineRun for the location-check stage, with a recording runner."""
    from pipeline_stages.context import PipelineControl, PipelineParams, PipelineRun

    event = threading.Event()
    if abort:
        event.set()

    def should_abort(flag):
        return flag.is_set() or (cancel_after is not None and len(calls) >= cancel_after)

    control = PipelineControl(
        should_abort=should_abort, should_abort_without_pause=should_abort,
        pause_checkpoint=lambda: False, cancellation_requested=lambda: False,
        pause_or_cancel_pending=lambda: False,
    )
    return PipelineRun(
        job={"id": "job-1"}, runner=MagicMock(), db_path=db._db_path, workspace_id=db.active_workspace_id,
        params=PipelineParams(exclude_photo_ids=exclude), abort=event,
        stages={"location_checks": {"status": "pending", "count": 0}}, result={"stages": {}}, errors=[],
        collection_id=collection_id, database_factory=Database,
        emit_progress=MagicMock(), update_stages=MagicMock(), control=control,
    )


def _run_stage(db, **kwargs):
    from pipeline_stages.location_checks import location_checks_stage

    run = _stage_run(db, **kwargs)
    location_checks_stage(run)
    return run, run.runner.update_step.call_args.kwargs


@pytest.fixture
def trip(app_and_db):
    """Two located photos (birds; birds and a mammal), one unlocated, in one collection."""
    app, db = app_and_db
    first, second, third = [photo["id"] for photo in db.photos.list_page()]
    _locate(db, first)
    _locate(db, second, (40.7, -74.1))
    _predict(db, first, "Brandt's Cormorant", "Phalacrocorax penicillatus")
    _predict(db, second, "Western Gull", "Larus occidentalis")
    _predict(db, second, "Coyote", "Canis latrans", MAMMAL, model="iNat21")
    _predict(db, third, "Western Gull", "Larus occidentalis")
    collection = db.collections.add("Everything", "[]")
    db.commit()
    return app, db, collection, (first, second, third)


def test_stage_checks_the_owed_locations_and_reports_them(trip, answers):
    _app, db, collection, _ids = trip
    calls, _lists = answers
    run, final = _run_stage(db, collection_id=collection)

    assert sorted(calls) == [
        (32.75, -117.25, 50, "birds"), (40.75, -74.25, 50, "birds"), (40.75, -74.25, 50, "mammals"),
    ]
    assert run.stages["location_checks"]["status"] == "completed" and not run.errors and not run.notes
    assert run.result["stages"]["location_checks"] == {
        "photos": 3, "no_location": 1, "locations": 2, "requests": 3, "checked": 2, "not_checked": 0,
        "species": 5, "requests_failed": 0, "requests_not_made": 0,
    }
    assert final["status"] == "completed" and final["error_count"] == 0
    assert final["summary"] == (
        "2 locations checked with iNaturalist (5 species listed); "
        "1 photo with predictions has no location and cannot be checked"
    )
    assert final["progress"] == {"current": 3, "total": 3}

    # A second run owes nothing, asks nothing and says so.
    calls.clear()
    again, final = _run_stage(db, collection_id=collection)
    assert calls == [] and not again.errors
    assert final["summary"].startswith("Nothing to ask iNaturalist: 2 locations were checked in the last 90 days")
    assert again.result["stages"]["location_checks"]["requests"] == 0


def test_stage_fetches_only_missing_and_stale_lists(trip, answers):
    _app, db, collection, _ids = trip
    calls, _lists = answers
    newyork = cell_for(40.7, -74.1)
    _store(db, "birds")  # fresh
    _store(db, "birds", cell=newyork, age_days=120)  # stale
    _run_stage(db, collection_id=collection)
    assert sorted(calls) == [(40.75, -74.25, 50, "birds"), (40.75, -74.25, 50, "mammals")]


def test_stage_off_makes_no_request_and_says_so(trip, answers):
    _app, db, collection, _ids = trip
    calls, _lists = answers
    db.workspaces.update(db.require_workspace_id(), config_overrides={"species_location_checks": False})
    db.commit()
    run, final = _run_stage(db, collection_id=collection)
    assert calls == [] and not run.errors
    assert run.stages["location_checks"]["status"] == "skipped"
    assert final["summary"] == (
        "Skipped: species location checks are off in Settings; nothing was sent to iNaturalist"
    )
    assert db.location_checklists.states([CELL.key]) == {}


def test_stage_records_an_error_for_unchecked_locations_and_keeps_its_counts(trip, answers):
    _app, db, collection, _ids = trip
    calls, lists = answers
    lists["mammals"] = labels.SpeciesCountsUnavailable("Could not fetch page 1 of Mammals species from iNaturalist")
    run, final = _run_stage(db, collection_id=collection)

    # The stage ends completed so the later stages run; its error fails the job.
    assert run.stages["location_checks"]["status"] == "completed" and len(calls) == 3
    assert run.errors == [
        "[location_checks] 1 of 2 locations were not checked with iNaturalist. Requests failed for 1 "
        "(Could not fetch page 1 of Mammals species from iNaturalist). "
        "No new answer was stored for them; run Process again to retry."
    ]
    assert not run.notes
    result = run.result["stages"]["location_checks"]
    assert (result["checked"], result["not_checked"], result["requests_failed"]) == (1, 1, 1)
    assert final["error_count"] == 1 and final["status"] == "completed"
    assert final["summary"].startswith(
        "1 of 2 locations checked with iNaturalist; 1 not checked because a request failed"
    )


def test_stage_says_when_it_stopped_asking(trip, answers):
    _app, db, collection, _ids = trip
    _calls, lists = answers
    lists["birds"] = lists["mammals"] = labels.SpeciesCountsUnavailable("offline")
    run, _final = _run_stage(db, collection_id=collection)
    assert run.errors == [
        "[location_checks] 2 of 2 locations were not checked with iNaturalist. Requests failed for 2 "
        "(offline), and Vireo stopped asking after 2 failures in a row. "
        "No new answer was stored for them; run Process again to retry."
    ]
    assert run.result["stages"]["location_checks"]["requests_not_made"] == 1


def test_stage_cancelled_aborted_or_without_its_collection(trip, answers):
    _app, db, collection, ids = trip
    calls, _lists = answers

    aborted, final = _run_stage(db, abort=True, collection_id=collection)
    assert aborted.stages["location_checks"]["status"] == "skipped" and final["summary"] == "Skipped"
    gone, final = _run_stage(db, collection_id=collection + 999)
    assert gone.stages["location_checks"]["status"] == "skipped" and not gone.errors
    assert "no longer exists" in final["summary"]
    assert calls == []

    cancelled, final = _run_stage(db, collection_id=collection, cancel_after=1, calls=calls)
    assert len(calls) == 1 and not cancelled.errors
    # The first list (San Diego's birds) arrived before the cancel; New York's two were never asked.
    assert final["summary"].startswith("Cancelled (1 of 2 locations checked with iNaturalist)")
    assert cancelled.result["stages"]["location_checks"]["requests_not_made"] == 2

    # Excluded photos are out of the run: only the unlocated photo is left.
    calls.clear()
    only, final = _run_stage(db, collection_id=collection, exclude={ids[0], ids[1]})
    assert calls == [] and final["summary"] == (
        "Nothing to check: no photo has both a location and a prediction for a kind Vireo checks; "
        "1 photo with predictions has no location and cannot be checked"
    )
    assert only.result["stages"]["location_checks"]["no_location"] == 1


def test_stage_runs_in_a_pipeline_job_after_classification():
    import pipeline_job

    steps = [step["id"] for step in pipeline_job._pipeline_step_defs(
        pipeline_job.PipelineParams(), ["m"], [{"id": "m", "name": "M"}], None,
    )]
    assert steps.index("classify:m") < steps.index("location_checks") < steps.index("extract_masks")
    # A run that skips classification still checks the predictions already stored.
    skipped = [step["id"] for step in pipeline_job._pipeline_step_defs(
        pipeline_job.PipelineParams(skip_classify=True), [], [], None,
    )]
    assert "location_checks" in skipped
    assert "location_checks" in pipeline_job._initial_stages()
    assert "location_checks" in pipeline_job.STAGE_WEIGHTS


@pytest.fixture
def outing(tmp_path, monkeypatch):
    """A catalog whose photos exist on disk, laid out like ``trip``, for whole Process runs."""
    import config as cfg
    from PIL import Image
    from services import photo_ingest, workspace_folders

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    folder = tmp_path / "photos"
    folder.mkdir()
    with Database(str(tmp_path / "outing.db")) as db:
        folder_id = workspace_folders.add_folder(db, str(folder))
        ids = []
        for name in ("a.jpg", "b.jpg", "c.jpg"):
            Image.new("RGB", (16, 16), "black").save(folder / name)
            ids.append(photo_ingest.add_photo(db, folder_id, name, ".jpg", 100, 1_000_000.0))
        first, second, third = ids
        _locate(db, first)
        _locate(db, second, (40.7, -74.1))
        _predict(db, first, "Brandt's Cormorant", "Phalacrocorax penicillatus")
        _predict(db, second, "Western Gull", "Larus occidentalis")
        _predict(db, second, "Coyote", "Canis latrans", MAMMAL, model="iNat21")
        _predict(db, third, "Western Gull", "Larus occidentalis")
        collection = db.collections.add("Outing", json.dumps([{"field": "photo_ids", "value": ids}]))
        db.commit()
        yield db, collection


def _process(db, collection):
    """Run Process on the collection through a real JobRunner; return the finished job."""
    from jobs import JobRunner
    from pipeline_job import PipelineParams, run_pipeline_job
    from wait import wait_for_job_via_runner

    params = PipelineParams(
        collection_id=collection, skip_classify=True, skip_extract_masks=True, skip_regroup=True,
    )
    runner = JobRunner()
    workspace = db.require_workspace_id()
    job_id = runner.start(
        "pipeline", lambda job: run_pipeline_job(job, runner, db._db_path, workspace, params),
    )
    return wait_for_job_via_runner(runner, job_id)


def test_a_process_run_with_an_unreachable_inaturalist_fails_and_keeps_its_counts(outing, answers):
    """The rollup rule: the run ends failed naming the unchecked locations, its
    counts stay in the result, and the stages after the check still finish."""
    db, collection = outing
    calls, lists = answers
    lists["mammals"] = labels.SpeciesCountsUnavailable("Could not fetch page 1 of Mammals species from iNaturalist")

    job = _process(db, collection)
    assert job["status"] == "failed"
    (error,) = [e for e in job["errors"] if e.startswith("[location_checks]")]
    assert error.startswith("[location_checks] 1 of 2 locations were not checked with iNaturalist.")
    result = job["result"]
    assert result["ok"] is False and error not in result["notes"]
    assert result["stages"]["location_checks"] == {
        "photos": 3, "no_location": 1, "locations": 2, "requests": 3, "checked": 1, "not_checked": 1,
        "species": 4, "requests_failed": 1, "requests_not_made": 0,
    }
    steps = {step["id"]: step for step in job["steps"]}
    assert steps["location_checks"]["status"] == "completed"
    assert steps["location_checks"]["summary"].startswith(
        "1 of 2 locations checked with iNaturalist; 1 not checked because a request failed"
    )
    # The stages after it reached their own end; none was left pending by the failure.
    later = list(steps)[list(steps).index("location_checks") + 1:]
    assert later and all(steps[name]["status"] in ("completed", "skipped") for name in later), steps
    from job_runner.outcome import build_summary

    assert build_summary(job).startswith("1 of 2 locations were not checked with iNaturalist.")

    # The next run asks only for the list that failed, and ends completed.
    calls.clear()
    lists["mammals"] = [COYOTE]
    again = _process(db, collection)
    assert again["status"] == "completed", again["errors"]
    assert calls == [(40.75, -74.25, 50, "mammals")]
    assert again["result"]["stages"]["location_checks"]["checked"] == 1


def test_a_process_run_with_the_checks_off_asks_nothing(outing, answers):
    db, collection = outing
    calls, _lists = answers
    db.workspaces.update(db.require_workspace_id(), config_overrides={"species_location_checks": False})
    db.commit()
    job = _process(db, collection)
    assert job["status"] == "completed", job["errors"]
    assert calls == [] and "location_checks" not in job["result"]["stages"]
    step = next(step for step in job["steps"] if step["id"] == "location_checks")
    assert step["summary"] == (
        "Skipped: species location checks are off in Settings; nothing was sent to iNaturalist"
    )


# --- the Process plan ------------------------------------------------------


def test_plan_says_what_the_run_will_ask(trip, answers):
    from pipeline_plan import _location_checks_plan

    _app, db, _collection, ids = trip
    calls, _lists = answers
    config = db.effective_config()

    owed = _location_checks_plan(db, ids, config, False, classify_will_run=False)
    assert owed["state"] == "will-run"
    assert owed["summary"] == (
        "Will ask iNaturalist which species have research-grade observations near the photos' "
        "locations, each rounded to a half-degree grid: 2 locations to check (birds, mammals). "
        "1 photo with predictions has no location and cannot be checked."
    )
    assert owed["detail"] == {"locations": 2, "requests": 3, "no_location": 1}

    classifying = _location_checks_plan(db, ids, config, False, classify_will_run=True)
    assert classifying["state"] == "will-run"
    assert classifying["summary"] == (
        "After classification, will ask iNaturalist which species have research-grade observations "
        "near each photo location not checked in the last 90 days, rounded to a half-degree grid. "
        "The predictions stored so far need 2 locations checked; this run's classification can change that. "
        "1 photo with predictions has no location and cannot be checked."
    )

    _run_stage(db, collection_id=_collection)
    done = _location_checks_plan(db, None, config, False, classify_will_run=False)
    assert done["state"] == "done-prior"
    assert done["summary"].startswith(
        "Nothing to ask iNaturalist: the 2 locations these photos need were checked in the last 90 days."
    )
    assert "need none" in _location_checks_plan(db, ids, config, False, classify_will_run=True)["summary"]

    nothing = _location_checks_plan(db, [ids[2]], config, False, classify_will_run=False)
    assert nothing["state"] == "will-skip" and nothing["summary"].startswith("Nothing to check: no photo here")
    assert _location_checks_plan(db, ids, config, True, classify_will_run=False) == {
        "state": "will-skip", "summary": "No new photos to check",
    }
    off = _location_checks_plan(
        db, ids, {**config, "species_location_checks": False}, False, classify_will_run=True,
    )
    assert off == {
        "state": "will-skip",
        "summary": "Off: Species location checks are off in Settings. Nothing is sent to iNaturalist.",
    }
    # Describing a run never asks iNaturalist anything.
    assert len(calls) == 3


# --- what Review reads -----------------------------------------------------


def test_evidence_says_recorded_with_the_count_place_and_date(cormorant):
    app, db, _photo_id = cormorant
    fetched = _store(db)
    geo = _geography(app)["Brandt's Cormorant"]
    from nearby_species import local_date

    assert geo["state"] == "recorded_nearby" and geo["reason"] is None
    assert geo["explanation"] == (
        "iNaturalist has 2,311 research-grade observations of Brandt's Cormorant (Urile penicillatus) "
        "within 50 km of this photo's location rounded to a half-degree grid (32.75, -117.25) "
        f"(checked {local_date(fetched)})."
    )
    assert (geo["observation_count"], geo["species_listed"], geo["checked_at"]) == (2311, 2, fetched)
    assert geo["matched_by"] == "synonym" and geo["matched_taxon"]["taxon_id"] == 1289550
    assert geo["checked"] == {
        "latitude": 32.75, "longitude": -117.25, "radius_km": 50,
        "taxon_group": "birds", "quality_grade": "research",
    }
    assert geo["checked_url"] == (
        "https://www.inaturalist.org/observations?lat=32.75&lng=-117.25&radius=50"
        "&quality_grade=research&taxon_id=1289550"
    )
    # The photo's own position stays in the catalog fields and its own link.
    assert (geo["latitude"], geo["longitude"]) == SAN_DIEGO
    assert "taxon_name=Phalacrocorax+penicillatus" in geo["observations_url"]
    assert "Catalog GPS" in geo["source"]


def test_both_models_names_for_one_bird_are_recorded(cormorant):
    app, db, photo_id = cormorant
    _predict(db, photo_id, "Brandt's Cormorant (iNat)", "Urile penicillatus", model="iNat21", fingerprint="inat")
    _store(db)
    states = _geography(app)
    assert {geo["state"] for geo in states.values()} == {"recorded_nearby"}
    assert {geo["matched_by"] for geo in states.values()} == {"synonym", "scientific_name"}
    assert {geo["observation_count"] for geo in states.values()} == {2311}


def test_evidence_says_not_recorded_as_context_never_an_exclusion(cormorant):
    app, db, _photo_id = cormorant
    _store(db, species=[GULL])
    geo = _geography(app)["Brandt's Cormorant"]
    assert geo["state"] == "not_recorded_nearby" and "observation_count" not in geo
    assert geo["explanation"].startswith(
        "Phalacrocorax penicillatus is not among the 1 bird species iNaturalist lists "
        "with research-grade observations within 50 km of this photo's location rounded to a "
        "half-degree grid (32.75, -117.25) (checked "
    )
    assert geo["explanation"].endswith(
        "That does not rule it out: nearby observations are not a complete range, and iNaturalist "
        "may list it under another name. Check the location, the season and vagrants."
    )
    assert "taxon_id=3&view=species" in geo["checked_url"]


def test_not_recorded_changes_nothing_else_about_the_prediction(cormorant):
    """The fact is shown; no row is reordered, hidden, relabeled or given a review reason."""
    app, db, _photo_id = cormorant

    def rows():
        response = app.test_client().get("/api/predictions", query_string={"evidence": "1"})
        return response.get_json()["predictions"]

    before = rows()
    _store(db, species=[GULL])
    after = rows()
    assert after[0]["evidence"]["geography"]["state"] == "not_recorded_nearby"
    for row in (*before, *after):
        row["evidence"].pop("geography")
    assert after == before


def test_unknown_states_each_name_their_reason(app_and_db):
    app, db = app_and_db
    first, second, third = [photo["id"] for photo in db.photos.list_page()]
    _predict(db, first, "Unlocated Gull", "Larus occidentalis")
    for photo_id in (second, third):
        _locate(db, photo_id)
    _predict(db, second, "Western Gull", "Larus occidentalis")
    _predict(db, third, "Coyote", "Canis latrans", MAMMAL)

    states = _geography(app)
    assert states["Unlocated Gull"] == {
        "state": "unknown", "reason": "no_location",
        "explanation": "Vireo has no usable location for this photo (no GPS and no location keyword with "
                       "coordinates), so it cannot say whether this species has been recorded nearby.",
    }
    assert states["Western Gull"]["reason"] == states["Coyote"]["reason"] == "not_checked"
    assert states["Western Gull"]["explanation"].endswith("A Process run that includes this photo does that.")
    assert "taxon_name=Larus+occidentalis" in states["Western Gull"]["observations_url"]

    # Birds were checked here; mammals were not, and that is not "not recorded".
    _store(db, "birds", [GULL])
    states = _geography(app)
    assert states["Western Gull"]["state"] == "recorded_nearby"
    assert (states["Coyote"]["state"], states["Coyote"]["reason"]) == ("unknown", "group_not_checked")
    assert "which mammals are recorded" in states["Coyote"]["explanation"]

    # The last request for mammals failed: still unknown, with the date.
    db.location_checklists.record_failure(
        CELL.key, "mammals", latitude=CELL.latitude, longitude=CELL.longitude, radius_km=50,
        error="offline", attempted_at="2026-12-18T12:00:00+00:00",
    )
    db.commit()
    coyote = _geography(app)["Coyote"]
    assert (coyote["state"], coyote["reason"]) == ("unknown", "fetch_failed")
    assert "request to iNaturalist for the mammals near this photo's location failed" in coyote["explanation"]
    assert coyote["attempted_at"] == "2026-12-18T12:00:00+00:00"


def test_kinds_vireo_does_not_check_and_ranks_the_list_cannot_hold(app_and_db):
    app, db = app_and_db
    first, second, third = [photo["id"] for photo in db.photos.list_page()]
    for photo_id in (first, second, third):
        _locate(db, photo_id)
    _predict(db, first, "Black Widow", "Latrodectus hesperus", {"kingdom": "Animalia", "class": "Arachnida"})
    _predict(db, second, "Mallard × American Black Duck", "Anas platyrhynchos × rubripes")
    # A custom-label row with no source taxon: its stored class is a guess, not evidence.
    _predict(db, third, "Mystery Warbler", "Setophaga petechia", fingerprint="custom-list")
    _store(db, "birds", [GULL])
    states = _geography(app)
    assert (states["Black Widow"]["state"], states["Black Widow"]["reason"]) == ("unknown", "group_unsupported")
    assert "none of those groups (class Arachnida)" in states["Black Widow"]["explanation"]
    hybrid = states["Mallard × American Black Duck"]
    assert (hybrid["state"], hybrid["reason"]) == ("unknown", "rank_not_listed")
    assert "is a hybrid" in hybrid["explanation"]
    assert states["Mystery Warbler"]["state"] == "unknown"
    assert states["Mystery Warbler"]["reason"] in {"group_unknown", "species_unresolved"}


def test_the_setting_turns_the_statement_off_per_workspace(cormorant):
    import config as cfg

    app, db, _photo_id = cormorant
    _store(db)
    assert _geography(app)["Brandt's Cormorant"]["state"] == "recorded_nearby"

    # A workspace override turns it off here while the global setting stays on.
    workspace = db.require_workspace_id()
    db.workspaces.update(workspace, config_overrides={"species_location_checks": False})
    db.commit()
    off = _geography(app)["Brandt's Cormorant"]
    assert (off["state"], off["reason"]) == ("unknown", "checks_off")
    assert off["explanation"].startswith("Species location checks are off in Settings")
    assert "observation_count" not in off and "checked_url" not in off
    assert cfg.load()["species_location_checks"] is True
    # A photo with no position says the same thing, not that a location is missing.
    unlocated = db.photos.list_page()[1]["id"]
    _predict(db, unlocated, "Unlocated Gull", "Larus occidentalis")
    assert _geography(app)["Unlocated Gull"] == {
        "state": "unknown", "reason": "checks_off", "explanation": off["explanation"],
    }

    # Off globally, on for this workspace.
    cfg.save({**cfg.load(), "species_location_checks": False})
    db.workspaces.update(workspace, config_overrides={"species_location_checks": True})
    db.commit()
    assert _geography(app)["Brandt's Cormorant"]["state"] == "recorded_nearby"
    db.workspaces.update(workspace, config_overrides={})
    db.commit()
    assert _geography(app)["Brandt's Cormorant"]["reason"] == "checks_off"


def test_the_setting_is_declared_on_by_default_for_both_scopes():
    import config as cfg
    from config_schema import SCHEMA
    from services import process_runs

    entry = SCHEMA["species_location_checks"]
    assert cfg.DEFAULTS["species_location_checks"] is True
    assert (entry["type"], entry["scope"]) == ("bool", "both")
    assert entry["desc"].startswith(
        "Vireo asks iNaturalist which species have research-grade observations within 50 km of "
        "each photo's location, rounded to a half-degree grid."
    )
    # It decides what a run sends, so a described run covers it.
    assert "species_location_checks" not in process_runs.NOT_STAGE_SETTINGS


def test_reading_evidence_makes_no_request_and_few_queries(app_and_db):
    """Review reads thousands of rows that share a few cells: one lookup per cell and group."""
    app, db = app_and_db
    first, second, third = [photo["id"] for photo in db.photos.list_page()]
    for photo_id, name in ((first, "Gull one"), (second, "Gull two"), (third, "Gull three")):
        _locate(db, photo_id)
        _predict(db, photo_id, name, "Larus occidentalis")
    _store(db, "birds", [GULL])
    statements = []
    rows = [dict(row) for row in db.predictions.get_rows()]
    db.conn.set_trace_callback(statements.append)
    try:
        from services.prediction_evidence import attach_prediction_evidence

        # The conftest fixture fails the test if this reached the request.
        attach_prediction_evidence(db, rows, db.effective_config())
    finally:
        db.conn.set_trace_callback(None)
    assert {row["evidence"]["geography"]["state"] for row in rows} == {"recorded_nearby"}
    assert len([s for s in statements if "FROM location_checklists" in s]) == 2


def test_species_evidence_for_assistants_carries_the_same_state(cormorant):
    app, db, photo_id = cormorant
    _store(db)
    response = app.test_client().post("/api/photos/species-evidence", json={"photo_ids": [photo_id]})
    assert response.status_code == 200
    (subject,) = response.get_json()["photos"][0]["subjects"]
    geo = subject["predictions"][0]["evidence"]["geography"]
    assert geo == _geography(app)["Brandt's Cormorant"]
    assert geo["state"] == "recorded_nearby" and geo["observation_count"] == 2311
