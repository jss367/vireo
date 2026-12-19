"""The stored Highlights ranking (``services.highlight_rankings``).

The page reads a ranking stored in the catalog. These tests hold it to one
rule: whatever was written since it was stored, bringing it up to date gives
exactly the ranking a computation from nothing gives.
"""

import gzip
import json
import random
import shutil
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

import pytest
from canonical_schema import HIGHLIGHT_RANKING_INPUTS, highlight_ranking_triggers
from db import Database
from highlights_payload import (
    _RANKED_FIELDS,
    UNIDENTIFIED_KEY,
    HighlightsQuery,
    card_sections,
    ranked_highlight_cards,
    workspace_card_payload,
)
from services import catalog_deletion, highlight_rankings, keyword_tagging, species_choices
from services.highlight_rankings import RankingParams

SPECIES = ("Black Phoebe", "Snowy Egret", "Mallard", "Willet", "Sanderling", "Osprey")


def _folder(db, path="/shore"):
    fid = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES (?, ?, 'ok')", (path, path.strip("/")),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
        (db.require_workspace_id(), fid),
    )
    return fid


def _burst_time(day, minute):
    """A capture time among few days and minutes, seconds apart, so rows hold
    bursts: a photo's place then depends on the row's other capture times."""
    return f"2026-05-{1 + day % 3:02d}T10:{minute % 5:02d}:{(0, 4, 8, 30)[(day + minute) % 4]:02d}"


def _photo(db, fid, name, rng):
    measured = rng.random() < 0.8
    return db.conn.execute(
        """INSERT INTO photos (folder_id, filename, timestamp, flag, quality_score,
                               subject_tenengrad, bg_tenengrad, noise_estimate, subject_size,
                               subject_detail, crop_complete, bg_separation)
           VALUES (?, ?, ?, 'none', ?, ?, ?, ?, ?, ?, ?, ?)""",
        (fid, name, _burst_time(rng.randint(1, 28), rng.randint(0, 59)),
         round(rng.random(), 3) if measured else None,
         rng.random() * 900 if measured else None, rng.random() * 90 if measured else None,
         rng.random() * 4 if measured else None, rng.random() * 0.5 if measured else None,
         rng.random() * 30 if measured else None, rng.random(), rng.random()),
    ).lastrowid


def _detect(db, pid, rng, count=1):
    return db.detections.save(
        pid,
        [{"box": {"x": 0.05 + 0.45 * i, "y": 0.1, "w": 0.2 + 0.2 * rng.random(), "h": 0.3},
          "confidence": 0.5 + 0.5 * rng.random(), "category": "animal"} for i in range(count)],
        detector_model="MDV6",
    )


def _guess(db, det, rng):
    """A classifier's guess for a region, sometimes with a runner-up close
    enough that the photo is between two species."""
    first, second = rng.sample(SPECIES, 2)
    confidence = round(0.3 + 0.7 * rng.random(), 3)
    db.predictions.add(det, first, confidence, "m")
    if rng.random() < 0.4:
        # Often just enough that the two together reach the page's 70%.
        close = 0.75 - confidence
        runner_up = (
            close if 0 < close <= confidence and rng.random() < 0.6
            else min(confidence, 1 - confidence) * rng.random()
        )
        db.predictions.add(det, second, round(runner_up, 3), "m")


def _seed(db, rng, photos=60):
    """A workspace whose photos cover the ways one lands in a section."""
    fid = _folder(db)
    ids = []
    for index in range(photos):
        pid = _photo(db, fid, f"IMG_{index:04d}.jpg", rng)
        ids.append(pid)
        kind = rng.random()
        if kind < 0.15:
            continue  # no subject at all: Unidentified
        for det in _detect(db, pid, rng, 2 if rng.random() < 0.2 else 1):
            _guess(db, det, rng)
        if kind > 0.6:
            keyword_tagging.tag_photo(db, pid, db.keywords.add(rng.choice(SPECIES), is_species=True))
    db.commit()
    return fid, ids


def _plain(value):
    return json.loads(json.dumps(value))


def _fresh(db, query):
    return _plain(ranked_highlight_cards(db, query))


def _stored(db, query):
    """The whole stored ranking, every section's rows included."""
    ranked = highlight_rankings.ranked_cards(db, query, 20)
    repo = db.highlight_rankings
    for bucket in ranked["buckets"]:
        bucket["photos"] = repo.rows(bucket["species"])
    for row in ranked["undecided"]:
        row["photos"] = repo.rows(row["key"], other=True)
    if ranked["unidentified"]["photo_count"]:
        ranked["unidentified"]["photos"] = repo.rows(UNIDENTIFIED_KEY, other=True)
    return _plain(ranked)


def _assert_current(db, query=None):
    query = query or HighlightsQuery(scope="workspace")
    stored, fresh = _stored(db, query), _fresh(db, query)
    assert [b["species"] for b in stored["buckets"]] == [b["species"] for b in fresh["buckets"]]
    assert [r["key"] for r in stored["undecided"]] == [r["key"] for r in fresh["undecided"]]
    for mine, theirs in zip(stored["buckets"], fresh["buckets"], strict=True):
        assert mine == theirs, mine["species"]
    assert stored == fresh


@pytest.fixture
def ranked_db(app_and_db):
    _app, db = app_and_db
    rng = random.Random(11)
    fid, ids = _seed(db, rng)
    assert highlight_rankings.refresh(db)["mode"] == "full"
    return db, fid, ids, rng


def _first_in(db, species=None):
    """A photo of the largest species section (or of ``species``), with the name."""
    ranked = highlight_rankings.ranked_cards(db, HighlightsQuery(scope="workspace"), 20)
    bucket = max(
        (b for b in ranked["buckets"] if species in (None, b["species"])),
        key=lambda b: b["photo_count"],
    )
    return bucket["species"], bucket["photos"][0][0]


def test_first_read_stores_the_ranking_and_the_next_computes_nothing(ranked_db, monkeypatch):
    db, _fid, _ids, _rng = ranked_db
    _assert_current(db)

    def no_ranking(*_args, **_kwargs):
        raise AssertionError("a current ranking was computed again")

    monkeypatch.setattr(highlight_rankings, "card_sections", no_ranking)
    monkeypatch.setattr(highlight_rankings, "collect_highlight_buckets", no_ranking)
    assert highlight_rankings.refresh(db) == {"mode": "current"}
    ranked = highlight_rankings.ranked_cards(db, HighlightsQuery(scope="workspace"), 5)
    assert ranked["buckets"] and all(len(b["photos"]) <= 5 for b in ranked["buckets"])
    assert all(b["photo_count"] >= len(b["photos"]) for b in ranked["buckets"])


def test_a_write_that_touches_no_ranking_input_leaves_it_current(ranked_db):
    db, _fid, ids, _rng = ranked_db
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_mtime = 12345 WHERE id = ?", (ids[0],))
        db.conn.execute("UPDATE workspaces SET last_opened_at = datetime('now')")
        db.conn.execute(
            "INSERT INTO job_history (id, type, status, workspace_id) VALUES ('j1', 'scan', 'completed', ?)",
            (db.require_workspace_id(),),
        )
    assert not highlight_rankings.pending(db)
    assert highlight_rankings.refresh(db) == {"mode": "current"}


def test_rewriting_a_photo_with_the_same_values_marks_nothing(ranked_db):
    db, _fid, ids, _rng = ranked_db
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag = flag, rating = rating, quality_score = quality_score")
        db.conn.execute("UPDATE folders SET status = status")
    assert not highlight_rankings.pending(db)


@pytest.mark.parametrize("statement", [
    "UPDATE photos SET flag = 'flagged' WHERE id = :photo",
    "UPDATE photos SET flag = 'rejected' WHERE id = :photo",
    "UPDATE photos SET rating = 5 WHERE id = :photo",
    "UPDATE photos SET quality_score = 0.99, subject_tenengrad = 5000 WHERE id = :photo",
    "UPDATE photos SET quality_score = NULL WHERE id = :photo",
    "UPDATE photos SET timestamp = '2020-01-01T00:00:00' WHERE id = :photo",
    "UPDATE predictions SET confidence = 0.01 WHERE detection_id IN "
    "(SELECT id FROM detections WHERE photo_id = :photo)",
    "DELETE FROM predictions WHERE detection_id IN (SELECT id FROM detections WHERE photo_id = :photo)",
    "DELETE FROM detections WHERE photo_id = :photo",
    "UPDATE detections SET subject_verdict = 'not_animal' WHERE photo_id = :photo",
    "UPDATE detections SET detector_confidence = 0.01 WHERE photo_id = :photo",
    "INSERT INTO prediction_review (prediction_id, workspace_id, status) "
    "SELECT pr.id, :ws, 'rejected' FROM predictions pr JOIN detections d ON d.id = pr.detection_id "
    "WHERE d.photo_id = :photo",
    "DELETE FROM photo_keywords WHERE photo_id = :photo",
    "INSERT INTO photo_edit_recipes (photo_id, recipe_json) VALUES "
    "(:photo, '{\"crop\": {\"x\": 0.6, \"y\": 0.6, \"w\": 0.3, \"h\": 0.3}}')",
    "INSERT INTO species_representatives (species, photo_id, selected_order) VALUES (:species, :photo, 99)",
])
def test_one_changed_photo_ranks_only_its_sections_again(ranked_db, statement):
    db, _fid, _ids, _rng = ranked_db
    # A photo every statement changes: tagged, with a classified subject.
    photo = db.conn.execute(
        """SELECT pk.photo_id FROM photo_keywords pk
           JOIN detections d ON d.photo_id = pk.photo_id
           JOIN predictions pr ON pr.detection_id = d.id
           ORDER BY pk.photo_id LIMIT 1"""
    ).fetchone()[0]
    species = sorted(db.highlight_rankings.sections_holding([photo])[0])[0]
    with db.transaction():
        db.conn.execute(statement, {"photo": photo, "species": species, "ws": db.require_workspace_id()})
    assert highlight_rankings.pending(db)
    outcome = highlight_rankings.refresh(db)
    assert outcome["mode"] == "sections"
    assert 1 <= outcome["sections"] <= 3
    _assert_current(db)
    assert highlight_rankings.refresh(db) == {"mode": "current"}


@pytest.mark.parametrize("statement", [
    "INSERT INTO keywords (name, type) VALUES ('Brand New Keyword', 'general')",
    "UPDATE keywords SET name = name || ' renamed' WHERE is_species = 1",
    "UPDATE folders SET status = 'missing'",
    "DELETE FROM workspace_folders",
    "UPDATE workspaces SET config_overrides = '{\"detector_confidence\": 0.95}'",
])
def test_a_change_no_photo_owns_ranks_the_whole_workspace_again(ranked_db, statement):
    db, _fid, _ids, _rng = ranked_db
    with db.transaction():
        db.conn.execute(statement)
    assert highlight_rankings.refresh(db)["mode"] == "full"
    _assert_current(db)


def test_highlight_writes_rank_their_species_again(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    species, first = _first_in(db)
    rows = db.highlight_rankings.rows(species)
    second = rows[1][0]
    scope = species_choices.PhotoScope()
    for write in (
        lambda: species_choices.add_highlight(db, species, first, scope=scope),
        lambda: species_choices.add_highlight(db, species, second, scope=scope),
        lambda: species_choices.choose_best(db, species, second, scope=scope, reason="sharper"),
        lambda: species_choices.remove_highlight(db, species, first),
    ):
        with db.transaction():
            write()
        outcome = highlight_rankings.refresh(db)
        assert outcome == {"mode": "sections", "sections": 1}
        _assert_current(db)
    ranked = highlight_rankings.ranked_cards(db, HighlightsQuery(scope="workspace"), 20)
    bucket = next(b for b in ranked["buckets"] if b["species"] == species)
    assert bucket["photos"][0][0] == second
    assert bucket["best_decision"]["kind"] == "highlight"


def _highlights_of(db, fid, rng, members):
    """Photos tagged and highlighted as ``{name: (species, ...)}`` says,
    with no comparison between any two of them."""
    photos = {}
    for name, kinds in members.items():
        pid = photos[name] = _photo(db, fid, f"{name}.jpg", rng)
        for species in kinds:
            keyword_tagging.tag_photo(db, pid, db.keywords.add(species, is_species=True))
            db.set_species_representative(species, pid)
    return photos


def test_a_comparison_orders_every_species_that_shows_both_photos(ranked_db):
    """A comparison is between two photos, whatever species it was made
    for, so it orders them in every species they are both highlights of."""
    db, fid, _ids, rng = ranked_db
    with db.transaction():
        photos = _highlights_of(db, fid, rng, {
            "pair_a": ("Mallard", "Snowy Egret"), "pair_b": ("Mallard", "Snowy Egret"),
        })
    highlight_rankings.refresh(db)
    _assert_current(db)

    # Uncompared highlights are shown newest first, so the first comparison
    # reverses both species' rows.
    for better, worse in (("pair_a", "pair_b"), ("pair_b", "pair_a")):
        with db.transaction():
            species_choices.choose_best(db, "Mallard", photos[better], over=[photos[worse]], reason="sharper")
        assert highlight_rankings.refresh(db)["mode"] == "sections"
        _assert_current(db)
        for species in ("Mallard", "Snowy Egret"):
            order = [row[0] for row in db.highlight_rankings.rows(species)]
            assert order.index(photos[better]) < order.index(photos[worse]), species


def test_a_comparison_reaches_species_through_other_comparisons(ranked_db):
    """Willet shows neither photo of the new comparison and is reordered by
    it: s over p closes a circle (q over r, r over s, s over p, p over q), and
    the newest decisions win, so the oldest, q over r, stops counting."""
    db, fid, _ids, rng = ranked_db
    with db.transaction():
        photos = _highlights_of(db, fid, rng, {
            "q": ("Willet", "Sanderling"), "r": ("Willet", "Osprey"),
            "s": ("Osprey", "Mallard"), "p": ("Sanderling", "Mallard"),
        })
        db.species_choices.record("Willet", photos["q"], [photos["r"]])
        db.species_choices.record("Osprey", photos["r"], [photos["s"]])
        db.species_choices.record("Sanderling", photos["p"], [photos["q"]])
    highlight_rankings.refresh(db)
    _assert_current(db)

    def willet():
        return [row[0] for row in db.highlight_rankings.rows("Willet") if row[0] in (photos["q"], photos["r"])]

    assert willet() == [photos["q"], photos["r"]]

    with db.transaction():
        closing = db.species_choices.record("Mallard", photos["s"], [photos["p"]])
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)
    # Uncompared again, so the newer highlight is shown first.
    assert willet() == [photos["r"], photos["q"]]

    # Taking the comparison back lets q over r count again.
    with db.transaction():
        db.conn.execute("DELETE FROM species_choices WHERE id = ?", (closing,))
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)
    assert willet() == [photos["q"], photos["r"]]


def test_a_deleted_photo_leaves_its_sections(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    species, photo = _first_in(db)
    catalog_deletion.delete_photos(db, [photo])
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    assert photo not in db.highlight_rankings.photo_ids_in([species])
    _assert_current(db)


def test_a_capture_time_that_takes_a_photo_out_of_its_burst_ranks_its_rows_again(ranked_db):
    """A row shows each burst once before its other photos, so one photo's
    capture time decides where the others of its burst stand."""
    db, _fid, _ids, _rng = ranked_db
    moved, more = _RANKED_FIELDS.index("burst_mate"), _RANKED_FIELDS.index("burst_more")
    row = next(
        db.highlight_rankings.rows(section) for section in sorted(db.highlight_rankings.sections_holding(_ids)[0])
        if any(card[moved] for card in db.highlight_rankings.rows(section))
    )
    lead = next(card for card in row if card[more])
    mate = next(card for card in row if card[moved])

    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp = '2031-01-01T00:00:00' WHERE id = ?", (mate[0],))
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp = '2031-01-02T00:00:00' WHERE id = ?", (lead[0],))
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)


def test_a_statement_with_its_own_conflict_clause_still_marks_the_ranking(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    species, photo = _first_in(db)
    # SQLite applies the firing statement's conflict clause inside the
    # trigger, so marking the same species twice must not depend on one.
    for order in (7, 8):
        with db.transaction():
            db.conn.execute(
                "INSERT OR REPLACE INTO species_representatives (species, photo_id, selected_order) "
                "VALUES (?, ?, ?)", (species, photo, order),
            )
            db.conn.execute(
                "UPDATE OR ABORT species_representatives SET selected_order = selected_order + 1 "
                "WHERE species = ?", (species,),
            )
            db.conn.execute("UPDATE OR FAIL photos SET rating = ? WHERE id = ?", (order % 5, photo))
            db.conn.execute("UPDATE OR FAIL photos SET rating = ? WHERE id = ?", (order % 4, photo))
    assert highlight_rankings.refresh(db) == {"mode": "sections", "sections": 1}
    _assert_current(db)


def test_a_new_photo_and_a_new_species_join_the_ranking(ranked_db):
    db, fid, _ids, rng = ranked_db
    with db.transaction():
        pid = _photo(db, fid, "new.jpg", rng)
    assert highlight_rankings.refresh(db) == {"mode": "sections", "sections": 1}
    assert pid in db.highlight_rankings.photo_ids_in([], True)
    with db.transaction():
        for det in _detect(db, pid, rng):
            db.predictions.add(det, "Reddish Egret", 0.97, "m")
    highlight_rankings.refresh(db)
    assert db.highlight_rankings.photo_ids_in(["Reddish Egret"]) == {pid}
    assert pid not in db.highlight_rankings.photo_ids_in([], True)
    _assert_current(db)


def test_filters_the_ranking_is_stored_for(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    for params in (
        RankingParams(confirmation="confirmed"),
        RankingParams(confidence_threshold=0.9),
        RankingParams(min_quality=0.5),
        RankingParams(),
    ):
        assert highlight_rankings.refresh(db, params)["mode"] == "full"
        query = HighlightsQuery(
            scope="workspace", min_quality=params.min_quality,
            confidence_threshold=params.confidence_threshold, confirmation_filter=params.confirmation,
        )
        _assert_current(db, query)
        # Without filters of its own a refresh keeps the stored ones.
        assert highlight_rankings.refresh(db) == {"mode": "current"}


def test_the_highlight_filter_is_read_off_the_stored_sections(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    species, photo = _first_in(db)
    with db.transaction():
        species_choices.add_highlight(db, species, photo, scope=species_choices.PhotoScope())
    for selection in ("yes", "no", "all"):
        query = HighlightsQuery(scope="workspace", highlight_filter=selection)
        before = highlight_rankings.refresh(db)
        assert before["mode"] in ("sections", "current")
        stored = _plain(highlight_rankings.ranked_cards(db, query, 500))
        fresh = _fresh(db, query)
        assert stored == fresh
        if selection == "yes":
            assert [b["species"] for b in stored["buckets"]] == [species]
            assert stored["unidentified"]["photo_count"] == 0


def test_new_ranking_rules_or_settings_rank_again(ranked_db, monkeypatch):
    import config

    db, _fid, _ids, _rng = ranked_db
    monkeypatch.setattr(highlight_rankings, "RANKING_VERSION", highlight_rankings.RANKING_VERSION + 1)
    assert highlight_rankings.pending(db)
    assert highlight_rankings.refresh(db)["mode"] == "full"
    config.set("detector_confidence", 0.99)
    assert highlight_rankings.refresh(db)["mode"] == "full"
    _assert_current(db)
    # Either setting that puts location picks in force, globally or in the workspace.
    for setting in ("species_location_picks", "species_location_checks"):
        config.set(setting, False)
        assert highlight_rankings.refresh(db)["mode"] == "full"
        db.workspaces.update(db.require_workspace_id(), config_overrides={setting: True})
        db.commit()
        assert highlight_rankings.refresh(db)["mode"] == "full"
        _assert_current(db)


def _pick_lower_guess(db, photo):
    """Store a location pick naming one of the photo's regions by its lower-scored guess."""
    guesses: dict[int, list[int]] = {}
    for detection, prediction in db.conn.execute(
        """SELECT pr.detection_id, pr.id FROM predictions pr
           JOIN detections d ON d.id = pr.detection_id
           WHERE d.photo_id = ? ORDER BY pr.detection_id, pr.confidence DESC, pr.id DESC""", (photo,),
    ):
        guesses.setdefault(detection, []).append(prediction)
    for detection, predictions in guesses.items():
        if len(predictions) > 1:
            db.conn.execute(
                """INSERT OR REPLACE INTO location_picks
                       (workspace_id, detection_id, photo_id, prediction_id, displaced_prediction_id,
                        cell, taxon_group, min_score, decided_at)
                   VALUES (?, ?, ?, ?, ?, 'cell', 'birds', 0.3, '2026-01-01T00:00:00+00:00')""",
                (db.require_workspace_id(), detection, photo, predictions[-1], predictions[0]),
            )
            return detection
    return None


def test_a_location_pick_moves_its_photo_to_the_chosen_species_and_back(ranked_db):
    db, _fid, ids, _rng = ranked_db
    with db.transaction():
        picked = [photo for photo in ids if _pick_lower_guess(db, photo) is not None]
    assert len(picked) > 5
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)
    cards = [
        dict(zip(_RANKED_FIELDS, row, strict=True))
        for section in [*_stored(db, HighlightsQuery(scope="workspace"))["buckets"],
                        *_stored(db, HighlightsQuery(scope="workspace"))["undecided"]]
        for row in section["photos"]
    ]
    assert any(card["location_pick"] for card in cards)
    # A write that removes a pick (its region's guess changed) ranks the photo again.
    with db.transaction():
        db.conn.execute(
            "UPDATE predictions SET confidence = confidence * 0.9 WHERE detection_id IN "
            "(SELECT detection_id FROM location_picks WHERE photo_id = ?)", (picked[0],),
        )
    assert db.conn.execute("SELECT COUNT(*) FROM location_picks WHERE photo_id = ?", (picked[0],)).fetchone()[0] == 0
    highlight_rankings.refresh(db)
    _assert_current(db)
    with db.transaction():
        db.conn.execute("DELETE FROM location_picks")
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)


def test_too_many_changes_rank_the_whole_workspace(ranked_db, monkeypatch):
    db, _fid, ids, _rng = ranked_db
    monkeypatch.setattr(highlight_rankings, "MAX_DIRTY_PHOTOS", 3)
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating = 4 WHERE id IN (?, ?, ?, ?)", ids[:4])
    assert highlight_rankings.refresh(db)["mode"] == "full"
    _assert_current(db)
    monkeypatch.setattr(highlight_rankings, "MAX_DIRTY_PHOTOS", 500)
    monkeypatch.setattr(highlight_rankings, "MAX_SECTION_PHOTOS", 2)
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating = 3 WHERE id = ?", (_first_in(db)[1],))
    assert highlight_rankings.refresh(db)["mode"] == "full"
    _assert_current(db)


def test_a_write_made_while_ranking_is_still_marked_afterwards(ranked_db, monkeypatch):
    db, _fid, _ids, _rng = ranked_db
    species, photo = _first_in(db)
    real = highlight_rankings.card_sections

    def rank_then_write(*args, **kwargs):
        sections = real(*args, **kwargs)
        # Another connection commits after this ranking read its snapshot.
        other = sqlite3.connect(db._db_path)
        other.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (photo,))
        other.commit()
        other.close()
        return sections

    with db.transaction():
        db.conn.execute("UPDATE highlight_rankings SET stale = 1")
    monkeypatch.setattr(highlight_rankings, "card_sections", rank_then_write)
    assert highlight_rankings.refresh(db)["mode"] == "full"
    monkeypatch.setattr(highlight_rankings, "card_sections", real)
    assert photo in db.highlight_rankings.photo_ids_in([species])
    assert highlight_rankings.pending(db)
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    assert photo not in db.highlight_rankings.photo_ids_in([species])
    _assert_current(db)


def test_an_interrupted_or_superseded_ranking_is_never_served(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    repo = db.highlight_rankings
    params = RankingParams()
    with db.transaction():
        repo.begin_rebuild(params.encoded(), highlight_rankings.fingerprint(), "interrupted")
    # The ranking that claimed it never finished: the next one starts over.
    assert highlight_rankings.pending(db)
    with db.transaction():
        assert repo.finish_rebuild("an older claim", {}) is False
    assert repo.section_names()
    assert highlight_rankings.refresh(db)["mode"] == "full"
    _assert_current(db)


def test_each_workspace_keeps_its_own_ranking(ranked_db):
    db, _fid, ids, rng = ranked_db
    first = db.require_workspace_id()
    second = db.create_workspace("Second")
    db.set_active_workspace(second)
    other_fid = _folder(db, "/second")
    with db.transaction():
        pid = _photo(db, other_fid, "elsewhere.jpg", rng)
        for det in _detect(db, pid, rng):
            db.predictions.add(det, "Osprey", 0.95, "m")
    assert highlight_rankings.refresh(db)["mode"] == "full"
    _assert_current(db)
    assert db.highlight_rankings.photo_ids_in(["Osprey"]) == {pid}
    # Linking a folder to any workspace can change which highlights count
    # in every other one, so the first workspace ranks whole once.
    db.set_active_workspace(first)
    assert highlight_rankings.refresh(db)["mode"] == "full"
    db.set_active_workspace(second)
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating = 5 WHERE id = ?", (ids[0],))
    # The photo is not in this workspace, so nothing here is ranked again.
    assert highlight_rankings.refresh(db) == {"mode": "sections", "sections": 0}
    db.set_active_workspace(first)
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    _assert_current(db)
    db.set_active_workspace(second)
    _assert_current(db)


def _some_highlights(conn, rng, count):
    """Up to ``count`` highlight rows, chosen by the test's own seed."""
    rows = conn.execute(
        "SELECT species, photo_id FROM species_representatives ORDER BY species, photo_id"
    ).fetchall()
    return rng.sample(rows, min(count, len(rows)))


def _random_write(db, rng, fid, ids):  # noqa: C901 - one branch per kind of write
    """One random write to a table the ranking reads; returns the photo ids left."""
    conn = db.conn
    photo = rng.choice(ids)
    species = rng.choice(SPECIES)
    kind = rng.randrange(23)
    if kind == 0:
        conn.execute("UPDATE photos SET flag = ? WHERE id = ?", (rng.choice(["none", "flagged", "rejected"]), photo))
    elif kind == 1:
        conn.execute("UPDATE photos SET rating = ? WHERE id = ?", (rng.randint(0, 5), photo))
    elif kind == 2:
        conn.execute(
            "UPDATE photos SET quality_score = ?, subject_tenengrad = ?, noise_estimate = ? WHERE id = ?",
            (rng.choice([None, round(rng.random(), 3)]), rng.random() * 900, rng.random() * 4, photo),
        )
    elif kind == 3:
        keyword_tagging.tag_photo(db, photo, db.keywords.add(species, is_species=True))
    elif kind == 4:
        conn.execute("DELETE FROM photo_keywords WHERE photo_id = ?", (photo,))
    elif kind == 5:
        for det in _detect(db, photo, rng):
            _guess(db, det, rng)
    elif kind == 6:
        conn.execute(
            "UPDATE predictions SET confidence = ? WHERE detection_id IN "
            "(SELECT id FROM detections WHERE photo_id = ?)", (round(rng.random(), 3), photo),
        )
    elif kind == 7:
        conn.execute(
            "INSERT OR REPLACE INTO prediction_review (prediction_id, workspace_id, status) "
            "SELECT pr.id, ?, ? FROM predictions pr JOIN detections d ON d.id = pr.detection_id "
            "WHERE d.photo_id = ?",
            (db.require_workspace_id(), rng.choice(["pending", "accepted", "rejected"]), photo),
        )
    elif kind == 8:
        conn.execute(
            "INSERT OR IGNORE INTO species_representatives (species, photo_id, selected_order) "
            "VALUES (?, ?, (SELECT COALESCE(MAX(selected_order), 0) + 1 FROM species_representatives))",
            (species, photo),
        )
    elif kind == 9:
        conn.execute("DELETE FROM species_representatives WHERE photo_id = ?", (photo,))
    elif kind == 10:
        row = _some_highlights(conn, rng, 1)
        if row:
            species_choices.choose_best(
                db, row[0]["species"], row[0]["photo_id"], scope=species_choices.PhotoScope(), reason="random",
            )
    elif kind == 11:
        conn.execute(
            "UPDATE detections SET subject_verdict = ? WHERE photo_id = ?",
            (rng.choice([None, "not_animal"]), photo),
        )
    elif kind == 12:
        conn.execute(
            "INSERT OR REPLACE INTO photo_edit_recipes (photo_id, recipe_json) VALUES (?, ?)",
            (photo, json.dumps({"crop": {"x": rng.random() * 0.5, "y": rng.random() * 0.5, "w": 0.4, "h": 0.4}})),
        )
    elif kind == 13 and len(ids) > 20:
        catalog_deletion.delete_photos(db, [photo])
        ids = [pid for pid in ids if pid != photo]
    elif kind == 14:
        ids = [*ids, _photo(db, fid, f"added_{rng.randrange(10**9)}.jpg", rng)]
    elif kind == 15:
        day = rng.randint(1, 28)
        conn.execute("UPDATE photos SET timestamp = ? WHERE id = ?", (_burst_time(day, day // 3), photo))
    elif kind == 16 and rng.random() < 0.2:
        conn.execute("UPDATE folders SET status = ? WHERE id = ?", (rng.choice(["ok", "missing", "partial"]), fid))
    elif kind == 17:
        # A highlight of one species becomes a highlight of another too.
        row = _some_highlights(conn, rng, 1)
        if row:
            keyword_tagging.tag_photo(db, row[0]["photo_id"], db.keywords.add(species, is_species=True))
            species_choices.add_highlight(db, species, row[0]["photo_id"], scope=species_choices.PhotoScope())
    elif kind == 18:
        # A comparison between two highlights, whatever species each is in.
        rows = _some_highlights(conn, rng, 2)
        if len(rows) == 2 and rows[0]["photo_id"] != rows[1]["photo_id"]:
            species_choices.choose_best(
                db, rows[0]["species"], rows[0]["photo_id"], over=[rows[1]["photo_id"]], reason="random",
            )
    elif kind == 19:
        choices = [row[0] for row in conn.execute("SELECT id FROM species_choices ORDER BY id")]
        if choices:
            conn.execute("DELETE FROM species_choices WHERE id = ?", (rng.choice(choices),))
    elif kind == 20:
        # The photo's active mask, sometimes one that covers no pixels.
        conn.execute(
            """INSERT INTO photo_masks (photo_id, variant, path, created_at, detector_model,
                                        prompt_x, prompt_y, prompt_w, prompt_h, subject_size)
               VALUES (?, 'sam', ?, 0, 'MDV6', 0.1, 0.1, 0.3, 0.3, ?)
               ON CONFLICT(photo_id, variant) DO UPDATE SET subject_size = excluded.subject_size""",
            (photo, f"{photo}.png", rng.choice([0.0, 0.2])),
        )
        conn.execute("UPDATE photos SET active_mask_variant = 'sam', mask_path = ? WHERE id = ?", (f"{photo}.png", photo))
    elif kind == 21:
        _pick_lower_guess(db, photo)
    elif kind == 22:
        conn.execute("DELETE FROM location_picks WHERE photo_id = ?", (photo,))
    return ids


@pytest.mark.parametrize("seed", range(6))
def test_any_sequence_of_writes_leaves_the_stored_ranking_equal_to_a_fresh_one(app_and_db, seed):
    _app, db = app_and_db
    rng = random.Random(seed)
    fid, ids = _seed(db, rng, photos=45)
    highlight_rankings.refresh(db)
    modes = {"current": 0, "sections": 0, "full": 0}
    for _step in range(70):
        with db.transaction():
            for _write in range(rng.choice([1, 1, 1, 3])):
                ids = _random_write(db, rng, fid, ids)
        modes[highlight_rankings.refresh(db)["mode"]] += 1
        _assert_current(db)
    # Most writes touch a few photos, so most steps rank a few sections.
    assert modes["sections"] > 35, modes


def test_two_requests_at_once_rank_once(ranked_db, monkeypatch):
    db, _fid, _ids, _rng = ranked_db
    with db.transaction():
        db.conn.execute("UPDATE highlight_rankings SET stale = 1")
    calls = []
    real = highlight_rankings.card_sections

    def counted(*args, **kwargs):
        calls.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(highlight_rankings, "card_sections", counted)
    results = []

    def read():
        thread_db = Database(db._db_path)
        try:
            thread_db.set_active_workspace(db.require_workspace_id())
            results.append(len(highlight_rankings.ranked_cards(
                thread_db, HighlightsQuery(scope="workspace"), 20,
            )["buckets"]))
        finally:
            thread_db.close()

    threads = [threading.Thread(target=read) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert len(results) == 4 and len(set(results)) == 1
    assert len(calls) == 1


def test_the_page_and_its_section_pages_come_from_the_stored_ranking(app_and_db, monkeypatch):
    app, db = app_and_db
    rng = random.Random(5)
    _seed(db, rng)
    client = app.test_client()
    url = "/api/highlights?scope=workspace&view=cards&limit_per_bucket=4"
    data = client.get(url).get_json()
    query = HighlightsQuery(scope="workspace", limit_per_bucket=4)
    expected = _plain(workspace_card_payload(db, query, ranked_highlight_cards(db, query)))
    assert data == expected
    assert any(bucket["has_more"] for bucket in data["buckets"])

    def no_ranking(*_args, **_kwargs):
        raise AssertionError("the page ranked the workspace instead of reading the stored ranking")

    import web.highlights as routes

    monkeypatch.setattr(routes, "ranked_highlight_cards", no_ranking)
    monkeypatch.setattr(highlight_rankings, "card_sections", no_ranking)
    assert client.get(url).get_json() == expected
    for bucket in data["buckets"]:
        rows = db.highlight_rankings.rows(bucket["species"])
        page = client.get("/api/highlights/bucket", query_string={
            "view": "cards", "scope": "workspace", "species": bucket["species"],
            "offset": 2, "limit": 3,
        }).get_json()
        assert [p["id"] for p in page["photos"]] == [row[0] for row in rows[2:5]]
        assert page["loaded_count"] == min(len(rows), 5)
        assert page["has_more"] == (len(rows) > 5)
        assert page["best_decision"] == bucket["best_decision"]
    other = client.get("/api/highlights/bucket", query_string={
        "view": "cards", "scope": "workspace", "species": "__unidentified__", "limit": 2,
    }).get_json()
    assert other["species"] == "Unidentified"
    assert [p["id"] for p in other["photos"]] == [
        row[0] for row in db.highlight_rankings.rows(UNIDENTIFIED_KEY, other=True)[:2]
    ]
    # A row under the species rows is paged by its key, with its header numbers.
    assert {row["kind"] for row in data["undecided"]} == {"pair", "low_confidence"}
    for row in data["undecided"]:
        rows = db.highlight_rankings.rows(row["key"], other=True)
        page = client.get("/api/highlights/bucket", query_string={
            "view": "cards", "scope": "workspace", "section": row["key"], "offset": 1, "limit": 2,
        }).get_json()
        assert [p["id"] for p in page["photos"]] == [r[0] for r in rows[1:3]]
        assert page["photo_count"] == row["photo_count"] == len(rows)
        assert page["has_more"] == (len(rows) > 3)
        for field in ("avg_confidence", "single_guess_count"):
            assert page.get(field) == row.get(field)
    absent = client.get("/api/highlights/bucket", query_string={
        "view": "cards", "scope": "workspace", "section": "__pair__:No Bird|Other Bird",
    })
    assert absent.status_code == 404
    missing = client.get("/api/highlights/bucket", query_string={
        "view": "cards", "scope": "workspace", "species": "No Such Bird",
    })
    assert missing.status_code == 404
    found = client.get(url + "&species=egret").get_json()
    assert [b["species"] for b in found["buckets"]] == ["Snowy Egret"]
    assert found["unidentified"]["photo_count"] == 0


def test_a_pick_made_through_the_api_shows_on_the_next_read(app_and_db):
    app, db = app_and_db
    _seed(db, random.Random(3))
    client = app.test_client()
    url = "/api/highlights?scope=workspace&view=cards"
    data = client.get(url).get_json()
    bucket = max(data["buckets"], key=lambda b: b["photo_count"])
    fields = data["card_fields"]
    last = dict(zip(fields, bucket["card_rows"][-1], strict=True))
    assert last["flag"] == "none"
    assert client.post(f"/api/photos/{last['id']}/flag", json={"flag": "flagged"}).status_code == 200
    again = client.get(url).get_json()
    same = next(b for b in again["buckets"] if b["species"] == bucket["species"])
    cards = [dict(zip(fields, row, strict=True)) for row in same["card_rows"]]
    picked = next(card for card in cards if card["id"] == last["id"])
    assert picked["flag"] == "flagged"
    assert cards.index(picked) < len(cards) - 1 or len(cards) == 1
    _assert_current(db)


def test_a_catalog_that_refuses_the_write_still_shows_the_page(app_and_db, monkeypatch):
    """Bringing the ranking up to date writes. A read must not fail because a
    writer holds the catalog: it is ranked on request instead."""
    app, db = app_and_db
    _seed(db, random.Random(5))
    db.commit()
    client = app.test_client()
    cards = {"scope": "workspace", "view": "cards"}
    expected = client.get("/api/highlights", query_string=cards).get_json()
    species = expected["buckets"][0]["species"]
    rows = [{"species": species}, {"section": expected["undecided"][0]["key"]}]
    expected_rows = [
        client.get("/api/highlights/bucket", query_string={**cards, **row}).get_json() for row in rows
    ]
    refused = []

    def locked(*_args):
        refused.append(1)
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(highlight_rankings, "_refresh", locked)
    page = client.get("/api/highlights", query_string=cards)
    assert page.status_code == 200 and page.get_json() == expected
    assert len(refused) == 1
    for row, expected_row in zip(rows, expected_rows, strict=True):
        bucket = client.get("/api/highlights/bucket", query_string={**cards, **row})
        assert bucket.status_code == 200 and bucket.get_json() == expected_row
    assert len(refused) == 3

    # A failure that is not a refused write is a bug, and is not hidden.
    def broken(*_args):
        raise sqlite3.OperationalError("no such column: nope")

    monkeypatch.setattr(highlight_rankings, "_refresh", broken)
    with pytest.raises(sqlite3.OperationalError):
        highlight_rankings.ranked_cards(db, HighlightsQuery(scope="workspace"), 20)


def test_a_search_is_ranked_on_request_and_leaves_the_stored_ranking_alone(app_and_db):
    app, db = app_and_db
    _seed(db, random.Random(4))
    client = app.test_client()
    client.get("/api/highlights?scope=workspace&view=cards")
    before = db.highlight_rankings.state()
    found = client.get("/api/highlights?scope=workspace&view=cards&q=IMG_0001").get_json()
    assert found["meta"]["search"] == "IMG_0001"
    assert found["meta"]["eligible"] >= 1
    assert db.highlight_rankings.state() == before


def test_every_input_the_ranking_reads_is_watched(ranked_db):
    """Record every table and column the ranking reads and require a trigger
    for each, so a new read cannot leave a stored ranking stale unnoticed."""
    db, _fid, _ids, _rng = ranked_db
    species, photo = _first_in(db)
    with db.transaction():
        species_choices.add_highlight(db, species, photo, scope=species_choices.PhotoScope())
        db.conn.execute(
            "INSERT INTO photo_edit_recipes (photo_id, recipe_json) VALUES (?, ?)",
            (photo, '{"crop": {"x": 0.1, "y": 0.1, "w": 0.5, "h": 0.5}}'),
        )
    reads: dict[str, set[str]] = {}

    def record(action, table, column, _database, _source):
        if action == sqlite3.SQLITE_READ:
            reads.setdefault(table, set()).add(column)
        return sqlite3.SQLITE_OK

    query = HighlightsQuery(scope="workspace")
    db.conn.set_authorizer(record)
    try:
        card_sections(db, query, query.candidates(db, None))
        highlight_rankings._scope_summary(db, query)
    finally:
        db.conn.set_authorizer(None)

    watched = {table: columns for table, columns, _kind, _key in HIGHLIGHT_RANKING_INPUTS}
    # Not inputs: views (their tables are reported too), SQLite's JSON table
    # function, and rows that cannot change under a stored ranking.
    not_inputs = {
        "photo_workspace_visibility": "a view over photos, workspace_folders and workspace_photos",
        "workspace_visible_folders": "a view over workspace_folders, workspace_photos and photos",
        "json_each": "a table-valued function over a bound parameter",
        "sqlite_master": "the schema",
    }
    # Columns read that a row keeps for life, or that are read only because a
    # query selects the whole row.
    fixed = {
        "photos": {"id"},
        "keywords": {"id"},
        "taxa": {"id"},
        "folders": {"id"},
        "workspaces": {
            "id", "name", "created_at", "last_opened_at", "ui_state", "tabs", "pinned_at",
            "last_grouped_at", "last_group_fingerprint",
        },
    }
    unwatched = {}
    for table, columns in reads.items():
        if table in not_inputs:
            continue
        if table not in watched:
            unwatched[table] = sorted(columns)
        elif watched[table] is not None:
            missing = columns - set(watched[table]) - fixed.get(table, set())
            if missing:
                unwatched[table] = sorted(missing)
    assert not unwatched, (
        "The Highlights ranking reads these, but no trigger marks the stored ranking when "
        f"they change. Add them to canonical_schema.HIGHLIGHT_RANKING_INPUTS: {unwatched}"
    )
    assert len(reads) >= 15


def test_every_declared_trigger_exists_in_the_catalog(ranked_db):
    db, _fid, _ids, _rng = ranked_db
    present = {row[0] for row in db.conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'")}
    declared = [name for name, _sql in highlight_ranking_triggers()]
    assert len(declared) == len(set(declared)) > 50
    assert set(declared) <= present


def test_a_catalog_from_an_older_release_gets_every_trigger(tmp_path, monkeypatch):
    """``create_tables`` runs before the migrations that add watched columns,
    so the triggers must wait for the migration that adds the ranking."""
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
    # Read before the catalog is opened, which would create a missing trigger.
    with closing(sqlite3.connect(db_path)) as conn:
        present = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'")}
    assert {name for name, _sql in highlight_ranking_triggers()} <= present
    db = Database(str(db_path))
    try:
        assert highlight_rankings.refresh(db)["mode"] == "full"
        _assert_current(db)
    finally:
        db.close()


# --- the Process stage and the startup job ----------------------------------


def _stage_run(db, *, abort=False, factory=Database):
    from unittest.mock import MagicMock

    from pipeline_stages.context import PipelineControl, PipelineParams, PipelineRun

    event = threading.Event()
    if abort:
        event.set()
    control = PipelineControl(
        should_abort=lambda flag: flag.is_set(), should_abort_without_pause=lambda flag: flag.is_set(),
        pause_checkpoint=lambda: False, cancellation_requested=lambda: False,
        pause_or_cancel_pending=lambda: False,
    )
    return PipelineRun(
        job={"id": "job-1"}, runner=MagicMock(), db_path=db._db_path, workspace_id=db.active_workspace_id,
        params=PipelineParams(), abort=event,
        stages={"rank_highlights": {"status": "pending"}}, result={"stages": {}}, errors=[],
        collection_id=None, database_factory=factory,
        emit_progress=MagicMock(), update_stages=MagicMock(), control=control,
    )


def test_the_process_stage_ranks_what_the_run_changed(ranked_db):
    from pipeline_stages.rank_highlights import rank_highlights_stage

    db = ranked_db[0]
    db.conn.execute("UPDATE photos SET flag = 'flagged' WHERE id = ?", (_first_in(db)[1],))
    db.commit()

    run = _stage_run(db)
    rank_highlights_stage(run)

    assert run.stages["rank_highlights"]["status"] == "completed" and not run.errors
    assert run.result["stages"]["rank_highlights"] == {"mode": "sections"}
    final = run.runner.update_step.call_args.kwargs
    assert final["status"] == "completed" and final["summary"] == "Ranked the species that changed"
    assert not highlight_rankings.pending(db)
    _assert_current(db)

    # Nothing changed since: the stage says so and computes nothing.
    again = _stage_run(db)
    rank_highlights_stage(again)
    assert again.runner.update_step.call_args.kwargs["summary"] == "Highlights ranking already up to date"


def test_the_process_stage_is_skipped_when_aborted_and_reports_a_failure(ranked_db):
    from pipeline_stages.rank_highlights import rank_highlights_stage

    db = ranked_db[0]
    db.conn.execute("UPDATE photos SET flag = 'flagged' WHERE id = ?", (_first_in(db)[1],))
    db.commit()

    aborted = _stage_run(db, abort=True)
    rank_highlights_stage(aborted)
    assert aborted.stages["rank_highlights"]["status"] == "skipped" and not aborted.errors
    assert highlight_rankings.pending(db)

    def locked(_path):
        raise sqlite3.OperationalError("database is locked")

    failed = _stage_run(db, factory=locked)
    rank_highlights_stage(failed)
    assert failed.stages["rank_highlights"]["status"] == "failed"
    assert failed.errors == ["[rank_highlights] Fatal: database is locked"]
    assert failed.runner.update_step.call_args.kwargs["status"] == "failed"
    # The page still gets a correct ranking: it brings it up to date on read.
    _assert_current(db)


def test_the_startup_job_ranks_a_workspace_that_is_behind_and_then_stays_quiet(app_and_db):
    from wait import wait_for_job_via_runner

    app, db = app_and_db
    _seed(db, random.Random(11))
    db.commit()
    runner = app._job_runner

    def ranking_jobs():
        return [job for job in runner.list_jobs() if job["type"] == "highlight-ranking"]

    app._kickoff_highlight_ranking()
    (started,) = ranking_jobs()
    job = wait_for_job_via_runner(runner, started["id"])
    assert job["status"] == "completed" and job["origin"] == "system"
    assert job["result"] == {
        "mode": "full", "noop": False, "summary": "Ranked every species for Highlights",
    }
    assert not highlight_rankings.pending(db)
    _assert_current(db)

    # Current: no second job.
    app._kickoff_highlight_ranking()
    assert len(ranking_jobs()) == 1
