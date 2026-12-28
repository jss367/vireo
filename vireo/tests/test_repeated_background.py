"""A high relative score on the same foreground rocks in two short sequences."""

import pytest
from services import catalog_deletion, highlight_rankings, keyword_tagging
from species_memberships import photo_species_memberships

BIRD = "Least Sandpiper"
BOAR = "Wild Boar"
DOLPHIN = "Northern Right Whale Dolphin"
CAT = "Serval"
SHREW = "Western Water Shrew"
ROCKS = (.60, .74, .38, .18)
REFRAMED = (.56, .80, .37, .20)
ORDERS = {BIRD: "Charadriiformes", DOLPHIN: "Artiodactyla", CAT: "Carnivora", SHREW: "Eulipotyphla"}


def _frame(db, folder, second, guess, box=ROCKS, *, camera="Z 8", model="BioCLIP", fingerprint="list",
           lead=.14, confidence=.88, detection=.7, primary=True, order=None):
    photo = db.conn.execute(
        """INSERT INTO photos (folder_id, filename, camera_model, timestamp, quality_score, flag)
           VALUES (?, ?, ?, ?, .8, 'none')""",
        (folder, f"frame-{second}.jpg", camera, f"2026-01-02T07:27:{second:06.3f}"),
    ).lastrowid
    boxes = [(box, detection)]
    if primary:
        boxes.insert(0, ((.4, .36, .1, .07), .9))
    regions = db.detections.save(
        photo, [{"box": dict(zip("xywh", coords, strict=True)), "confidence": score, "category": "animal"}
                for coords, score in boxes], detector_model="megadetector-v6",
    )
    for region in regions:
        secondary = region == regions[-1]
        species = guess if secondary else BIRD
        db.predictions.add(
            region, species, confidence if secondary else .99, model, labels_fingerprint=fingerprint,
            taxonomy={"order": order or ORDERS.get(species)},
        )
        db.model_runs.record_classifier_match_score(
            region, model, fingerprint, .30 + lead if secondary else .64, top_species=species,
            score_kind="cosine", background_score=.30, background_prompt="rocks",
        )
    db.commit()
    return photo, regions[-1]


@pytest.fixture
def shore(app_and_db):
    app, db = app_and_db
    folder = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES ('/beach', 'beach', 'ok')",
    ).lastrowid
    db.conn.execute("INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
                    (db.catalog_key, folder))
    db.commit()
    return app.test_client(), db, folder


def _names(db, photo):
    row, = db.species_curation.get_highlights_candidates(None, photo_id=photo)
    return {m.species for m in photo_species_memberships(row)}


def test_rocks_do_not_open_three_species_but_keep_their_predictions(shore):
    client, db, folder = shore
    frames = [
        _frame(db, folder, 20.44, BOAR, detection=.506),
        _frame(db, folder, 20.5, DOLPHIN), _frame(db, folder, 20.55, DOLPHIN),
        _frame(db, folder, 46.68, CAT, REFRAMED), _frame(db, folder, 46.80, CAT, REFRAMED),
        _frame(db, folder, 46.85, CAT, REFRAMED, confidence=.9639, lead=.167),
    ]
    pid, region = frames[-1]
    keyword_tagging.tag_photo(db, pid, db.keywords.add(BIRD, is_species=True))
    db.commit()
    rows = client.get(f"/api/highlights?folder_id={folder}").get_json()["buckets"]
    assert [(r["species"], r["photo_count"]) for r in rows] == [(BIRD, 6)]
    assert all(_names(db, photo) == {BIRD} for photo, _ in frames)
    inspector = client.get(f"/api/photos/{pid}/pipeline").get_json()
    rock = next(r for r in inspector["regions"] if r["detection_id"] == region)
    assert rock["highlights_role"] == "conflicting_labels"
    assert set(rock["conflicting_labels"]) == {BOAR, DOLPHIN, CAT}
    assert rock["top_species"] == CAT
    review = client.get("/api/predictions?evidence=1").get_json()["predictions"]
    evidence = next(r["evidence"] for r in review if r["detection_id"] == region)
    assert "Possible background" in evidence["reasons"][0]
    assert set(evidence["conflicting_labels"]) == {BOAR, DOLPHIN, CAT}
    assert "consensus" not in evidence
    result = client.post("/api/highlights/confirm", json={"photo_ids": [pid], "species": CAT})
    assert result.get_json()["skipped"] == [{"photo_id": pid, "reason": "no_prediction"}]
    assert db.conn.execute("SELECT subject_verdict FROM detections WHERE id = ?", (region,)).fetchone()[0] is None
    assert db.conn.execute("SELECT COUNT(*) FROM predictions WHERE detection_id = ?", (region,)).fetchone()[0] == 1


@pytest.mark.parametrize("change", [
    {"camera": "Other camera"}, {"camera": None}, {"model": "Another model"}, {"fingerprint": "other"},
    {"box": (.02, .74, .38, .18)}, {"lead": .32}, {"detection": .42}, {"confidence": .22},
    {"second": 50.001}, {"guess": DOLPHIN}, {"order": "Artiodactyla"},
])
def test_unrelated_or_inconclusive_votes_do_not_hide_a_second_animal(shore, change):
    _, db, folder = shore
    pid, _ = _frame(db, folder, 20, BOAR)
    _frame(db, folder, 20.5, DOLPHIN)
    _frame(db, folder, **{"second": 22, "guess": CAT, **change})
    assert _names(db, pid) == {BIRD, BOAR}


def test_conflict_needs_a_close_repeat_and_separate_frames(shore):
    _, db, folder = shore
    pid, _ = _frame(db, folder, 20, BOAR)
    _frame(db, folder, 21, DOLPHIN, REFRAMED)
    _frame(db, folder, 22, CAT, REFRAMED)
    assert _names(db, pid) == {BIRD, BOAR}
    _frame(db, folder, 23, CAT)
    assert _names(db, pid) == {BIRD}


# A slight shift leaves a smaller part of the rocks visible in the corner.
# The early boxes cover 43% of the larger box in the pair, and over 50%
# when compared with the typical extent of the three close repeats.
CLIPPED = (.65, .825, .35, .175)
REPEAT = (.61, .80, .39, .20)
EARLY = (.60, .735, .38, .18)


def test_edge_clipping_uses_close_repeats_even_before_any_dismissals(shore):
    client, db, folder = shore
    for second, species in enumerate([BOAR, DOLPHIN, CAT], 20):
        _frame(db, folder, second, species, EARLY)
    _frame(db, folder, 43, SHREW, REPEAT)
    pid, region = _frame(db, folder, 45, SHREW, CLIPPED)
    assert _names(db, pid) == {BIRD, SHREW}
    highlight_rankings.refresh(db)
    assert pid in db.highlight_rankings.photo_ids_in([SHREW])
    other, second_repeat = _frame(db, folder, 46, SHREW, REPEAT)
    assert _names(db, pid) == {BIRD}
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    assert pid not in db.highlight_rankings.photo_ids_in([SHREW])
    inspector = client.get(f"/api/photos/{pid}/pipeline").get_json()
    rock = next(r for r in inspector["regions"] if r["detection_id"] == region)
    assert set(rock["conflicting_labels"]) == {BOAR, DOLPHIN, CAT, SHREW}
    assert rock["nearby_dismissals"] == 0
    # An earlier dismissal still locates the area without adding a label.
    db.detections.set_subject_verdict(second_repeat, "not_animal")
    db.commit()
    assert _names(db, pid) == {BIRD}
    catalog_deletion.delete_photos(db, [other])
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    assert pid in db.highlight_rankings.photo_ids_in([SHREW])


@pytest.mark.parametrize("offset, repeat, early", [
    (.06, REPEAT, EARLY),  # Same relative positions away from any edge.
    (0, CLIPPED, EARLY),  # Repeats do not support a larger visible area.
    (0, REPEAT, (.61, .725, .38, .18)),  # Too far from the target itself.
])
def test_nearby_animals_stay_separate_without_evidence_of_edge_clipping(shore, offset, repeat, early):
    _, db, folder = shore

    def shift(box):
        x, y, width, height = box
        return x - offset, y - offset, width, height

    for second, species in enumerate([BOAR, DOLPHIN, CAT], 20):
        _frame(db, folder, second, species, shift(early))
    _frame(db, folder, 43, SHREW, shift(repeat))
    _frame(db, folder, 44, SHREW, shift(repeat))
    pid, _ = _frame(db, folder, 45, SHREW, shift(CLIPPED))
    assert _names(db, pid) == {BIRD, SHREW}


def test_overlapping_boxes_in_one_photo_do_not_make_a_third_vote(shore):
    _, db, folder = shore
    pid, _ = _frame(db, folder, 20, BOAR)
    other, _ = _frame(db, folder, 21, DOLPHIN)
    _, extra = _frame(db, folder, 22, CAT, REFRAMED)
    db.conn.execute("UPDATE detections SET photo_id = ? WHERE id = ?", (other, extra))
    db.commit()
    assert _names(db, pid) == {BIRD, BOAR}


def test_a_region_on_top_of_the_main_subject_is_not_scenery(shore):
    _, db, folder = shore
    box = (.36, .32, .26, .19)
    pid, _ = _frame(db, folder, 20, BOAR, box)
    _frame(db, folder, 21, DOLPHIN, box)
    _frame(db, folder, 22, CAT, box)
    assert _names(db, pid) == {BIRD, BOAR}


def test_stable_second_species_survives_a_few_stray_guesses(shore):
    _, db, folder = shore
    pid, _ = _frame(db, folder, 20, CAT)
    _frame(db, folder, 21, BOAR)
    _frame(db, folder, 22, DOLPHIN)
    _frame(db, folder, 23, CAT)
    _frame(db, folder, 24, CAT)
    assert _names(db, pid) == {BIRD, CAT}


def test_repeated_dismissals_count_against_a_majority_without_reusing_rejected_labels(shore):
    client, db, folder = shore
    pid, region = _frame(db, folder, 20, CAT)
    _frame(db, folder, 21, BOAR)
    _frame(db, folder, 22, DOLPHIN)
    _frame(db, folder, 23, CAT)
    _frame(db, folder, 24, CAT)
    for second in (25, 26):
        _, dismissed = _frame(db, folder, second, "Ringtail")
        db.detections.set_subject_verdict(dismissed, "not_animal")
        db.commit()
        if second == 25:
            assert _names(db, pid) == {BIRD, CAT}
    assert _names(db, pid) == {BIRD}
    review = client.get("/api/predictions?evidence=1").get_json()["predictions"]
    evidence = next(r["evidence"] for r in review if r["detection_id"] == region)
    assert set(evidence["conflicting_labels"]) == {BOAR, DOLPHIN, CAT}
    assert evidence["nearby_dismissals"] == 2
    assert any("2 other photos" in r for r in evidence["reasons"])
    inspector = client.get(f"/api/photos/{pid}/pipeline").get_json()
    rock = next(r for r in inspector["regions"] if r["detection_id"] == region)
    assert rock["nearby_dismissals"] == 2


def test_single_photo_evidence_keeps_the_region_without_recommending_it(shore, monkeypatch):
    client, db, folder = shore
    monkeypatch.setattr("services.species_review_evidence._label_selection", lambda db: {"fingerprint": "list"})
    pid, region = _frame(db, folder, 20, BOAR)
    _frame(db, folder, 21, DOLPHIN)
    _frame(db, folder, 50, CAT)
    result = client.post("/api/photos/species-evidence", json={"photo_ids": [pid]}).get_json()
    assert [c["species_identity"]["name"] for c in result["candidate_selections"]] == [BIRD]
    rock = next(s for s in result["photos"][0]["subjects"] if s["detection_id"] == region)
    assert rock["retained"]
    assert set(rock["predictions"][0]["evidence"]["conflicting_labels"]) == {BOAR, DOLPHIN, CAT}


def test_observer_decisions_and_primary_subjects_win(shore):
    _, db, folder = shore
    _frame(db, folder, 20, BOAR)
    _frame(db, folder, 21, DOLPHIN)
    pid, region = _frame(db, folder, 22, CAT)
    single, _ = _frame(db, folder, 23, CAT, primary=False)
    assert _names(db, single) == {CAT}
    assert _names(db, pid) == {BIRD}
    db.predictions.set_evidence_review(region, "subject_valid")
    assert _names(db, pid) == {BIRD, CAT}
    db.predictions.set_evidence_review(region, "unreviewed")
    assert _names(db, pid) == {BIRD}
    keyword_tagging.tag_photo(db, pid, db.keywords.add(CAT, is_species=True))
    assert CAT in _names(db, pid)
    photo, chosen = _frame(db, folder, 24, BOAR)
    db.subjects.set_choice(photo, chosen)
    assert BOAR in _names(db, photo)


@pytest.mark.parametrize("change", ["timestamp", "camera", "move", "delete", "verdict", "valid", "match", "superseded"])
def test_cached_ranking_updates_neighbors_when_a_vote_changes(shore, change):
    _, db, folder = shore
    pid, _ = _frame(db, folder, 20, BOAR)
    _frame(db, folder, 21, DOLPHIN)
    new_folder = db.conn.execute(
        "INSERT INTO folders (path, name, status) VALUES ('/forest', 'forest', 'ok')",
    ).lastrowid
    db.conn.execute("INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)",
                    (db.catalog_key, new_folder))
    db.commit()
    highlight_rankings.refresh(db)
    assert pid in db.highlight_rankings.photo_ids_in([BOAR])
    other, region = _frame(db, folder, 22, CAT)
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    assert pid not in db.highlight_rankings.photo_ids_in([BOAR])
    if change == "delete":
        catalog_deletion.delete_photos(db, [other])
    else:
        with db.transaction():
            if change == "timestamp":
                db.conn.execute("UPDATE photos SET timestamp = NULL WHERE id = ?", (other,))
            elif change == "camera":
                db.conn.execute("UPDATE photos SET camera_model = 'Other' WHERE id = ?", (other,))
            elif change == "move":
                db.conn.execute("UPDATE photos SET folder_id = ? WHERE id = ?", (new_folder, other))
            elif change == "verdict":
                db.detections.set_subject_verdict(region, "not_animal")
            elif change == "valid":
                db.predictions.set_evidence_review(region, "subject_valid")
            elif change == "match":
                db.conn.execute("UPDATE classifier_match_scores SET background_score = NULL WHERE detection_id = ?",
                                (region,))
            else:
                db.predictions.add(region, CAT, .99, "BioCLIP", labels_fingerprint="new list")
    assert highlight_rankings.refresh(db)["mode"] == "sections"
    assert _names(db, pid) == {BIRD, BOAR}
    assert pid in db.highlight_rankings.photo_ids_in([BOAR])
