"""Automatic website selections use per-animal evidence without revising the catalog."""

import os
from types import SimpleNamespace

import pytest
import site_selections
from highlights_payload import species_site_payloads
from photo_preparation import PreparationCache
from publication import Publication, ReviewNeeded, Version, _prepare_species_selection, prepare_site
from publication_quality import Appearance
from publication_species import SelectionReview, WebsiteSubjects
from services import keyword_tagging, photo_ingest, workspace_folders


@pytest.fixture
def frame(db, tmp_path):
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Wetlands")

    def create(filename, *labels, boxes=((.35, .35, .3, .3),), detector="megadetector-v6"):
        pid = photo_ingest.add_photo(db, folder, filename, ".jpg", 100, 1.0, width=1200, height=800)
        for label in labels:
            keyword_tagging.tag_photo(db, pid, db.keywords.add(label, is_species=True))
        regions = db.detections.save(pid, [
            {"box": dict(zip("xywh", box, strict=True)), "confidence": .95 - i * .1, "category": "animal"}
            for i, box in enumerate(boxes)
        ], detector)
        db.conn.execute("UPDATE photos SET quality_score=.8 WHERE id=?", (pid,))
        db.commit()
        return {"id": pid, "filename": filename, "timestamp": None, "quality_score": .8, "highlight_score": .8}, regions

    return create


def _check(db, photo, species, *, override=None, **fields):
    pid = photo["id"]
    subjects = WebsiteSubjects(db, lambda: None)
    return dict(subjects.check(dict(species=species, **fields), [pid], {pid: override} if override else {}))[pid]


def _prepare(db, monkeypatch, entries, *, cover=None, limit=1, highlights=False):
    run = Publication(db, "/cache", db.effective_config())
    monkeypatch.setattr(run, "_version", lambda c: Version(Appearance(.8, 500, 0, 1), None, False))
    monkeypatch.setattr(run, "_focus", lambda *args: None)
    life = {"species": [] if highlights else entries, "meta": {}}
    gallery = {"buckets": entries if highlights else [], "meta": {}, "unidentified": {"photos": []}}
    prepare_site(run, life, gallery, {"photos_per_species": limit, "limit_per_bucket": limit, "cover_id": cover})
    return run, gallery["buckets"] if highlights else life["species"]


@pytest.mark.parametrize("highlights", [False, True])
def test_two_models_dispute_a_pick_and_a_matching_unflagged_photo_replaces_it(db, frame, monkeypatch, highlights):
    ducks, [bird] = frame("ducks.jpg", "Canada Goose")
    goose, [subject] = frame("goose.jpg", "Canada Goose")
    db.predictions.add(bird, "Northern Shoveler", .96, "one")
    db.predictions.add(bird, "Spotted Sandpiper", .75, "two")
    db.predictions.add(subject, "Canada Goose", .94, "one")
    ducks["flag"] = "flagged"
    entry = {"species": "Canada Goose", "photos": [ducks, goose]}
    run, [published] = _prepare(db, monkeypatch, [entry], highlights=highlights)
    assert published["photos"] == [goose]
    assert published["best_decision"] == {"kind": "publication", "photo_id": goose["id"]}
    assert run.changed == ["Canada Goose — ducks.jpg → goose.jpg"]
    assert not run.review
    assert (run.checked, run.skipped) == (2, 0)


@pytest.mark.parametrize("choice", ["highlight", "cover"])
def test_explicit_choices_are_never_replaced_by_predictions(db, frame, monkeypatch, choice):
    photo, [det] = frame("bird.jpg", "Canada Goose")
    db.predictions.add(det, "Mallard", .99, "one")
    db.predictions.add(det, "Mallard", .95, "two")
    photo["is_highlighted"] = choice == "highlight"
    entry = {"species": "Canada Goose", "photos": [photo]}
    run, [published] = _prepare(db, monkeypatch, [entry], cover=photo["id"] if choice == "cover" else None)
    assert published["best"] == photo
    assert not run.review


def test_shared_frame_is_evaluated_separately_for_each_species(db, frame, monkeypatch):
    pond, (large, small) = frame("pond.jpg", "American White Pelican", "American Coot",
                                boxes=((.2, .2, .45, .45), (.75, .7, .07, .08)))
    db.predictions.add(large, "American White Pelican", .98, "one")
    db.predictions.add(small, "American Coot", .97, "one")
    pond["flag"] = "flagged"
    entries = [{"species": species, "photos": [pond]} for species in ("American Coot", "American White Pelican")]
    run, [published] = _prepare(db, monkeypatch, entries)
    assert published["species"] == "American White Pelican"
    assert len(run.review) == 1 and "American Coot" in run.review[0] and "main subject" in run.review[0]
    assert run.checked == 2


def test_no_replacement_from_outside_scope_or_from_an_unverified_candidate(db, frame, monkeypatch):
    photo, [bird] = frame("bird.jpg", "Canada Goose")
    unverified, _ = frame("unknown.jpg", "Canada Goose")
    _, [other] = frame("outside.jpg", "Canada Goose")
    db.predictions.add(bird, "Mallard", .96, "one")
    db.predictions.add(bird, "Northern Shoveler", .92, "two")
    db.predictions.add(other, "Canada Goose", .99, "one")
    entry = {"species": "Canada Goose", "photos": [dict(photo, flag="flagged"), unverified]}
    run, entries = _prepare(db, monkeypatch, [entry])
    assert not entries and len(run.review) == 1
    assert "multiple models" in run.review[0] and "Canada Goose" in run.review[0]


def test_replacement_ranking_preserves_other_slots_and_counts_each_photo_once(db, frame, monkeypatch):
    favorite, _ = frame("favorite.jpg", "Canada Goose")
    duck, [bird] = frame("duck.jpg", "Canada Goose")
    goose, [subject] = frame("goose.jpg", "Canada Goose")
    db.predictions.add(bird, "Mallard", .99, "one")
    db.predictions.add(bird, "Mallard", .97, "two")
    db.predictions.add(subject, "Canada Goose", .91, "one")
    favorite["is_highlighted"] = True
    duck["highlight_score"] = .95
    entry = {"species": "Canada Goose", "photos": [favorite, duck, goose]}
    run, [result] = _prepare(db, monkeypatch, [entry], limit=2)
    assert result["photos"] == [favorite, goose]
    assert (run.checked, run.skipped, run.candidate_total) == (3, 0, 3)
    assert not run.review

    # Keep the photo revision fixed to isolate the last check before commit.
    monkeypatch.setattr("publication._revision", lambda db, pid: "same")
    run.revisions = {p["id"]: "same" for p in result["photos"]}
    run.validate(run.revisions)
    prediction = db.predictions.get_live_rows_by_photo([goose["id"]])[goose["id"]][0]
    db.predictions.update_status(prediction["id"], "rejected")
    with pytest.raises(ValueError, match="changed"):
        run.validate(run.revisions)


def test_one_vote_per_live_model_on_the_same_animal(db, frame):
    photo, (bird, second) = frame("pond.jpg", "Canada Goose", boxes=((.2, .2, .4, .4), (.8, .7, .1, .1)))
    db.predictions.add(bird, "Mallard", .9, "one")
    db.predictions.add(bird, "Northern Shoveler", .8, "one")
    db.predictions.add(second, "Mallard", .95, "two")
    db.predictions.add(bird, "Mallard", .96, "old", labels_fingerprint="obsolete")
    db.predictions.add(bird, "Mallard", .95, "old", labels_fingerprint="current", status="rejected")
    assert not _check(db, photo, "Canada Goose").conflict
    db.predictions.add(bird, "Canada Goose", .75, "two")
    check = _check(db, photo, "Canada Goose")
    assert not check.conflict and not check.match


def test_a_small_background_animal_does_not_exempt_the_main_subject(db, frame):
    photo, (bird, small) = frame("pond.jpg", "Canada Goose", boxes=((.2, .2, .5, .5), (.8, .8, .05, .05)))
    db.predictions.add(bird, "Mallard", .96, "one")
    db.predictions.add(bird, "Mallard", .94, "two")
    db.predictions.add(small, "Canada Goose", .9, "one")
    assert "multiple models" in _check(db, photo, "Canada Goose").conflict


def test_a_matching_co_subject_keeps_a_shared_frame_publishable(db, frame):
    photo, (bird, other) = frame("pond.jpg", "Canada Goose", boxes=((.2, .2, .4, .4), (.65, .6, .3, .3)))
    db.predictions.add(bird, "Mallard", .96, "one")
    db.predictions.add(bird, "Mallard", .94, "two")
    db.predictions.add(other, "Canada Goose", .9, "one")
    assert not _check(db, photo, "Canada Goose").conflict


def test_background_or_whole_frame_guesses_cannot_overrule_a_tag(db, frame):
    photo, [det] = frame("pond.jpg", "Canada Goose", detector="full-image")
    db.predictions.add(det, "Dunlin", .99, "one")
    db.predictions.add(det, "Mallard", .98, "two")
    check = _check(db, photo, "Canada Goose")
    assert not check.conflict and not check.match


def test_source_identity_settles_both_name_collisions_and_aliases(db, frame):
    photo, [bird] = frame("parrot.jpg", "Red-crowned Amazon")
    taxon = {"taxon_id": 18976, "scientific_name": "Amazona viridigenalis"}
    db.predictions.add(bird, "Red-crowned Amazon", .98, "one", taxonomy=taxon)
    db.predictions.add(bird, "Red-crowned Parrot", .94, "two", taxonomy=taxon)
    assert _check(db, photo, "Red-crowned Amazon", inat_id=18997).conflict
    assert _check(db, photo, "Red-crowned Parrot", inat_id=18976).match


def test_sole_tag_is_checked_against_the_actual_crop(db, frame):
    photo, [bird] = frame("bird.jpg", "Belted Kingfisher")
    db.predictions.add(bird, "Belted Kingfisher", .99, "one")
    assert _check(db, photo, "Belted Kingfisher").match
    crop = {"version": 1, "crop": {"x": .01, "y": .01, "w": .2, "h": .2}}
    assert "crop" in _check(db, photo, "Belted Kingfisher", override=crop).conflict
    db.set_photo_edit_recipe(photo["id"], crop)
    assert "crop" in _check(db, photo, "Belted Kingfisher").conflict
    crop["adjustments"] = {"lens_profile": True}
    assert not _check(db, photo, "Belted Kingfisher", override=crop).conflict


def test_models_must_describe_the_main_animal_in_the_published_crop(db, frame):
    photo, (first, second) = frame("birds.jpg", "Canada Goose", boxes=((.1, .1, .3, .3), (.7, .7, .2, .2)))
    db.predictions.add(first, "Great Egret", .99, "one")
    db.predictions.add(second, "Mallard", .95, "one")
    db.predictions.add(second, "Mallard", .9, "two")
    assert not _check(db, photo, "Canada Goose").conflict
    crop = {"version": 1, "crop": {"x": .5, "y": .5, "w": .5, "h": .5}}
    assert "multiple models" in _check(db, photo, "Canada Goose", override=crop).conflict


def test_shortlist_limits_comparison_to_distinct_moments(db, frame):
    photos = []
    for index, second in enumerate([1, 1, 2, 3, 4]):
        photo, [bird] = frame(f"goose{index}.jpg", "Canada Goose")
        db.predictions.add(bird, "Canada Goose", .91, "one")
        photo["timestamp"] = f"2025-04-03T11:00:0{second}.{index}"
        photos.append(photo)
    subjects = WebsiteSubjects(db, lambda: None)
    assert subjects.alternatives({"species": "Canada Goose"}, photos, 1) == [photos[0], photos[2], photos[3]]


def test_family_label_cannot_borrow_an_unrelated_species_photo(db, frame, monkeypatch):
    photo, _ = frame("blackbird.jpg", "Red-winged Blackbird")
    entry = {"species": "Thrushes", "taxon_rank": "family", "photos": [photo]}
    run, entries = _prepare(db, monkeypatch, [entry])
    assert not entries
    assert "Thrushes" in run.review[0] and "species tag" in run.review[0]


def test_automatic_highlight_still_needs_to_show_the_named_species(db, frame, monkeypatch):
    photo, [det] = frame("bird.jpg", "Canada Goose")
    db.predictions.add(det, "Mallard", .99, "one")
    db.predictions.add(det, "Mallard", .95, "two")
    photo.update(is_highlighted=True, highlight_rank=1)
    decision = {"kind": "highlight", "agent_selected": True}
    entry = {"species": "Canada Goose", "photos": [photo], "best_decision": decision}
    run, published = _prepare(db, monkeypatch, [entry])
    assert not published
    assert any("No clear replacement" in note for note in run.review)


def _goose_row(*photos):
    return {"species": "Canada Goose", "photos": list(photos)}


def _settle(db, *moments, count=1, **options):
    review = SelectionReview(db)
    moments = [m if isinstance(m, list) else [m] for m in moments]
    [chosen] = review.settle([(_goose_row(*(p for m in moments for p in m)), moments)], count, **options)
    return [p["filename"] for p in chosen], review


def test_disputed_photo_gives_way_to_the_next_one_that_matches(db, frame):
    ducks, [bird] = frame("ducks.jpg", "Canada Goose")
    unknown, _ = frame("unknown.jpg", "Canada Goose")
    goose, [subject] = frame("goose.jpg", "Canada Goose")
    db.predictions.add(bird, "Mallard", .8, "one")
    db.predictions.add(bird, "Mallard", .7, "two")
    db.predictions.add(subject, "Canada Goose", .9, "one")

    chosen, review = _settle(db, ducks, unknown, goose)
    assert chosen == ["goose.jpg"] and not review.kept
    assert review.changed == ["Canada Goose — ducks.jpg → goose.jpg "
                              "(multiple models disagree with the label on the main subject)"]
    # A choice made by hand stands, and so does the rest of a longer row.
    assert _settle(db, dict(ducks, is_highlighted=True), goose)[0] == ["ducks.jpg"]
    assert _settle(db, unknown, ducks, goose, count=2)[0] == ["unknown.jpg", "goose.jpg"]
    # Another frame of the same burst serves before a later moment, and once.
    assert _settle(db, [ducks, unknown, goose])[0] == ["goose.jpg"]
    assert _settle(db, [ducks, goose], unknown, count=2)[0] == ["goose.jpg", "unknown.jpg"]
    # With every photo shown there is nothing to replace, only to report.
    chosen, review = _settle(db, ducks, goose, count=None)
    assert chosen == ["ducks.jpg", "goose.jpg"] and not review.changed
    assert len(review.kept) == 1


def test_a_photo_picked_without_measurements_is_listed_when_there_was_a_choice(db, frame):
    unmeasured, measured = (
        dict(frame(f"{name}.jpg", "Canada Goose")[0], is_analyzed=detail is not None, subject_detail=detail)
        for name, detail in (("unmeasured", None), ("measured", 40.0)))
    assert _settle(db, unmeasured, measured)[1].unmeasured == ["Canada Goose — unmeasured.jpg"]
    assert _settle(db, measured, unmeasured)[1].unmeasured == []
    # With one photo, or one the user chose, measurements would change nothing.
    assert _settle(db, unmeasured)[1].unmeasured == []
    assert _settle(db, dict(unmeasured, is_highlighted=True), measured)[1].unmeasured == []


def test_the_better_of_a_burst_mate_and_a_later_moment_replaces_a_disputed_photo(db, frame):
    stump, [bird] = frame("stump.jpg", "Canada Goose")
    db.predictions.add(bird, "Mallard", .8, "one")
    db.predictions.add(bird, "Mallard", .7, "two")
    photos = {}
    for name in ("mate", "later", "last"):
        photos[name], [bird] = frame(f"{name}.jpg", "Canada Goose")
        db.predictions.add(bird, "Canada Goose", .9, "one")

    def settled(mate, later, count=1, **last):
        burst = [stump, dict(photos["mate"], quality_score=.5, highlight_score=mate)]
        rest = [dict(photos["later"], highlight_score=later, **{"quality_score": .5, **last}),
                dict(photos["last"], quality_score=.5, highlight_score=.1)]
        return _settle(db, burst, *rest, count=count)[0]

    assert settled(.5, .7) == ["later.jpg"]
    assert settled(.7, .5) == ["mate.jpg"]
    assert settled(.7, .5, count=2) == ["mate.jpg", "later.jpg"]
    # A rating gives an unmeasured photo a score, but measured ones still rank first.
    assert settled(.05, .06, quality_score=None) == ["mate.jpg"]


def test_a_later_photo_passed_over_once_serves_the_next_dispute(db, frame):
    disputed = []
    for name in ("one", "two"):
        photo, [bird] = frame(f"{name}.jpg", "Canada Goose")
        db.predictions.add(bird, "Mallard", .8, "a")
        db.predictions.add(bird, "Mallard", .7, "b")
        disputed.append(photo)
    good = []
    for name, score in (("mate", .7), ("later", .5)):
        photo, [bird] = frame(f"{name}.jpg", "Canada Goose")
        db.predictions.add(bird, "Canada Goose", .9, "a")
        good.append(dict(photo, quality_score=.5, highlight_score=score))
    chosen, review = _settle(db, [disputed[0], good[0]], disputed[1], good[1], count=2)
    assert chosen == ["mate.jpg", "later.jpg"] and not review.kept


def test_review_leaves_out_names_the_site_does_not_list(db, frame):
    db.conn.execute("INSERT INTO taxa (id, inat_id, name, common_name, rank) "
                    "VALUES (700, 7089, 'Branta canadensis', 'Canada Goose', 'species')")
    db.commit()
    for label in ("Canada Goose", "Mystery Goose"):
        _, [bird] = frame(f"{label}.jpg", label)
        db.predictions.add(bird, "Mallard", .8, "one")
        db.predictions.add(bird, "Mallard", .7, "two")
    db.conn.execute("UPDATE keywords SET taxon_id = 700 WHERE name = 'Canada Goose'")
    db.commit()

    def reviewed(gallery):
        review = SelectionReview(db)
        checklist, highlights = species_site_payloads(db, {
            "species_preset": "highlights", "photos_per_species": 1,
            "include_life_list": True, "include_highlights": gallery,
        }, settle=review.settle)
        names = {e["species"] for e in checklist["species"]} | {b["species"] for b in highlights["buckets"]}
        return {line.split(" — ")[0] for line in review.kept}, names

    # "Mystery Goose" is linked to no species, so only the gallery lists it.
    assert reviewed(gallery=False) == ({"Canada Goose"}, {"Canada Goose"})
    assert reviewed(gallery=True) == ({"Canada Goose", "Mystery Goose"}, {"Canada Goose", "Mystery Goose"})


def test_models_that_spell_one_species_differently_agree(db, frame):
    parrot, [bird] = frame("parrot.jpg", "Canada Goose")
    taxon = {"taxon_id": 18976, "scientific_name": "Amazona viridigenalis"}
    for name, model in (("Red-crowned Amazon", "one"), ("Red-crowned Parrot", "two")):
        db.predictions.add(bird, name, .6, model, taxonomy=taxon)
    assert _settle(db, parrot)[1].kept


def test_disputed_photo_stays_and_is_listed_when_nothing_better_exists(db, frame):
    ducks, [bird] = frame("ducks.jpg", "Canada Goose")
    unknown, _ = frame("unknown.jpg", "Canada Goose")
    db.predictions.add(bird, "Mallard", .96, "one")
    db.predictions.add(bird, "Northern Shoveler", .6, "two")
    chosen, review = _settle(db, ducks, unknown)
    assert chosen == ["ducks.jpg"] and not review.changed
    assert review.kept == ["Canada Goose — ducks.jpg: multiple models disagree with the label on the main subject"]


@pytest.mark.parametrize("names, sure, disputed", [
    (("Mallard", "Northern Shoveler"), .7, False),  # two guesses that contradict each other
    (("Mallard", "Northern Shoveler"), .95, True),
    (("Mallard", "Mallard"), .5, True),
])
def test_unsure_models_that_disagree_with_each_other_dispute_nothing(db, frame, names, sure, disputed):
    photo, [bird] = frame("bird.jpg", "Canada Goose")
    db.predictions.add(bird, names[0], sure, "one")
    db.predictions.add(bird, names[1], .5, "two")
    assert bool(_check(db, photo, "Canada Goose").conflict) is disputed


def _publish_selection(db, monkeypatch, photo, automatic=None):
    run = Publication(db, "/cache", db.effective_config())
    version = Version(Appearance(.8, 500, 0, 1), automatic, bool(automatic))
    monkeypatch.setattr(run, "_version", lambda c: run.versions.setdefault(c.pid, version))
    _prepare_species_selection(run, [_goose_row(photo), _goose_row(photo)], None)
    return run


def test_publishing_lists_a_disputed_label_instead_of_failing(db, frame, monkeypatch):
    photo, [bird] = frame("ducks.jpg", "Canada Goose")
    db.predictions.add(bird, "Mallard", .96, "one")
    db.predictions.add(bird, "Mallard", .9, "two")
    run = _publish_selection(db, monkeypatch, photo)
    assert run.review == ["Canada Goose — ducks.jpg: multiple models disagree with the label on the main subject"]
    assert not run.changed and not run._site_checks


def test_automatic_edit_that_loses_the_animal_is_dropped(db, frame, monkeypatch):
    photo, [bird] = frame("goose.jpg", "Canada Goose")
    db.predictions.add(bird, "Canada Goose", .96, "one")
    away = {"crop": {"x": .7, "y": .7, "w": .3, "h": .3}}
    run = _publish_selection(db, monkeypatch, photo, away)
    assert not run.overrides([photo["id"]]) and not run.review
    assert len(run.changed) == 1 and "goose.jpg: published without its automatic edit" in run.changed[0]
    assert len(run._site_checks) == 2


def _prepare_chosen(db, monkeypatch, entries, crops=None):
    """Publish an exact species selection; return the run and the files it prepared, in order."""
    run = Publication(db, "/cache", db.effective_config())
    prepared = []

    def version(candidate):
        prepared.append(candidate.pid)
        crop = (crops or {}).get(candidate.pid)
        result = Version(Appearance(.8, 500, 0, 1), {"crop": crop} if crop else None, bool(crop))
        run.versions[candidate.pid] = result
        return result

    monkeypatch.setattr(run, "_version", version)
    options = {"species_preset": "life", "photos_per_species": 1, "limit_per_bucket": 1}
    gallery = {"buckets": entries, "unidentified": {"photos": []}}
    try:
        prepare_site(run, {"species": entries}, gallery, options)
    except ReviewNeeded as error:
        return run, prepared, error.problems
    return run, prepared, []


def test_an_unavailable_photo_stops_a_site_before_other_photos_are_prepared(db, frame, monkeypatch):
    entries, ids = [], {}
    for name, seen in [("Mallard", "Mallard"), ("Canada Goose", "Mallard"), ("Osprey", "Osprey"),
                       ("Verdin", "Bushtit"), ("Killdeer", "Killdeer")]:
        photo, [det] = frame(f"{name}.jpg", name)
        db.predictions.add(det, seen, .96, "one")
        db.predictions.add(det, seen, .91, "two")
        entries.append({"species": name, "photos": [photo]})
        ids[name] = photo["id"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (ids["Killdeer"],))
    _, prepared, problems = _prepare_chosen(db, monkeypatch, entries)
    assert problems == ["Killdeer.jpg is unavailable. Review the species selection."]
    assert prepared == []
    # Disputed labels were settled when the photos were chosen; publishing lists them.
    run, prepared, problems = _prepare_chosen(db, monkeypatch, entries[:-1])
    reason = "multiple models disagree with the label on the main subject"
    assert problems == [] and len(prepared) == 4
    assert run.review == [f"Canada Goose — Canada Goose.jpg: {reason}", f"Verdin — Verdin.jpg: {reason}"]


def _goose_beside_a_mallard(db, frame):
    photo, (large, small) = frame("pond.jpg", "Canada Goose", boxes=((.1, .1, .4, .6), (.75, .75, .1, .1)))
    for region, name in ((large, "Mallard"), (small, "Canada Goose")):
        db.predictions.add(region, name, .96, "one")
        db.predictions.add(region, name, .91, "two")
    return photo, [{"species": "Canada Goose", "photos": [photo]}]


def test_an_automatic_crop_can_settle_a_label_conflict(db, frame, monkeypatch):
    photo, entries = _goose_beside_a_mallard(db, frame)
    run, prepared, problems = _prepare_chosen(db, monkeypatch, entries)
    assert problems == [] and len(run.review) == 1
    crop = {"x": .6, "y": .6, "w": .4, "h": .4}
    run, prepared, problems = _prepare_chosen(db, monkeypatch, entries, {photo["id"]: crop})
    assert problems == [] and prepared == [photo["id"]] and not run.review
    assert run.overrides([photo["id"]]) == {photo["id"]: {"crop": crop}}


def test_a_crop_that_removes_the_named_animal_is_not_published(db, frame, monkeypatch):
    photo, [det] = frame("goose.jpg", "Canada Goose")
    db.predictions.add(det, "Canada Goose", .96, "one")
    entries = [{"species": "Canada Goose", "photos": [photo]}]
    assert _prepare_chosen(db, monkeypatch, entries)[2] == []
    run, _, problems = _prepare_chosen(db, monkeypatch, entries, {photo["id"]: {"x": .7, "y": .7, "w": .3, "h": .3}})
    assert problems == [] and not run.review and not run.overrides([photo["id"]])
    assert run.changed == ["Canada Goose — goose.jpg: published without its automatic edit "
                           "(the crop excludes the identified subject)"]


_DISPUTED = "multiple models disagree with the label on the main subject"
_MALLARD_CROP = {"x": .3, "y": .3, "w": .4, "h": .4}


def _disputed_goose(db, frame):
    photo, [det] = frame("goose.jpg", "Canada Goose")
    db.predictions.add(det, "Mallard", .96, "one")
    db.predictions.add(det, "Mallard", .91, "two")
    return photo


@pytest.mark.parametrize("highlighted", [False, True])
def test_a_crop_to_an_animal_the_models_name_differently_is_not_published(db, frame, monkeypatch, highlighted):
    photo = {**_disputed_goose(db, frame), "is_highlighted": highlighted}
    entries = [{"species": "Canada Goose", "photos": [photo]}]
    run, _, problems = _prepare_chosen(db, monkeypatch, entries, {photo["id"]: _MALLARD_CROP})
    assert problems == [] and not run.overrides([photo["id"]])
    assert run.changed == [f"Canada Goose — goose.jpg: published without its automatic edit ({_DISPUTED})"]
    assert run.review == ([] if highlighted else [f"Canada Goose — goose.jpg: {_DISPUTED}"])


@pytest.mark.parametrize("recipe, from_copy", [
    ({"adjustments": {"exposure": .5}}, False),
    ({"crop": _MALLARD_CROP}, True),
])
def test_a_disputed_label_keeps_tone_edits_and_the_crop_of_a_virtual_copy(db, frame, monkeypatch, recipe, from_copy):
    photo = _disputed_goose(db, frame)
    run = Publication(db, "/cache", db.effective_config())
    version = Version(Appearance(.8, 500, 0, 1), recipe, True, from_copy=from_copy)
    monkeypatch.setattr(run, "_version", lambda c: run.versions.setdefault(c.pid, version))
    _prepare_species_selection(run, [_goose_row(photo)], None)
    assert run.overrides([photo["id"]]) == {photo["id"]: recipe} and not run.changed
    assert run.review == [f"Canada Goose — goose.jpg: {_DISPUTED}"]


def test_a_dropped_crop_is_dropped_for_every_species_that_shares_the_photo(db, frame, monkeypatch):
    photo, entries = _goose_beside_a_mallard(db, frame)
    keyword_tagging.tag_photo(db, photo["id"], db.keywords.add("Osprey", is_species=True))
    entries.append({"species": "Osprey", "photos": [photo]})
    crop = {"x": .6, "y": .6, "w": .4, "h": .4}
    run, _, problems = _prepare_chosen(db, monkeypatch, entries, {photo["id"]: crop})
    assert problems == [] and not run.overrides([photo["id"]])
    assert len(run.changed) == 1 and run.changed[0].startswith("Osprey — pond.jpg: ")
    assert not run._site_checks


def test_unusable_photos_stop_a_site_together_before_others_are_prepared(db, frame, monkeypatch):
    photos = [frame(f"{name}.jpg", "Canada Goose")[0] for name in ("good", "rejected", "gone")]
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (photos[1]["id"],))
    photos[2]["id"] += 1000
    prepared = []
    run = Publication(db, "/cache", db.effective_config())
    monkeypatch.setattr(run, "_version", lambda c: prepared.append(c.pid))
    with pytest.raises(ReviewNeeded) as stopped:
        _prepare_species_selection(run, [_goose_row(*photos)], None)
    assert stopped.value.problems == [
        f"{name}.jpg is unavailable. Review the species selection." for name in ("rejected", "gone")]
    assert photos[0]["id"] not in prepared


@pytest.fixture
def chosen_site(db, frame, tmp_path, monkeypatch):
    """Four chosen photos, and a function that publishes them and returns what it had to edit."""
    rows = [_goose_row(frame(f"goose{i}.jpg", "Canada Goose")[0]) for i in range(4)]
    for i in range(4):
        (tmp_path / f"goose{i}.jpg").write_bytes(b"original")
    edited = []

    def render(self, candidate, *args):
        edited.append(candidate.pid)
        return Version(Appearance(.9, 500, 0, 1), {"version": 1, "adjustments": {"exposure": .5}}, True)

    monkeypatch.setattr(Publication, "_best_render", render)

    def publish(entries=rows, **kwargs):
        edited.clear()
        run = Publication(db, str(tmp_path), db.effective_config(), cache_dir=tmp_path / "cache", **kwargs)
        try:
            _prepare_species_selection(run, entries, None)
        finally:
            publish.edited = list(edited)
        return run

    return rows, publish


def test_publishing_chosen_photos_again_reuses_their_edits(db, chosen_site, tmp_path):
    rows, publish = chosen_site
    ids = [row["photos"][0]["id"] for row in rows]
    first = publish()
    assert publish.edited == ids and len(first.overrides(ids)) == 4
    again = publish()
    assert publish.edited == [] and again.overrides(ids) == first.overrides(ids)
    assert again.summary(ids)["measurements_reused"] == 4
    again.validate(ids)
    # A smaller site reuses its share, and leaves the larger one's edits in place.
    publish(rows[:1])
    assert publish.edited == []
    # Only photos whose file or catalog entry changed are edited again.
    (tmp_path / "goose1.jpg").write_bytes(b"another original")
    with db.transaction():
        db.edits.set_photo_recipe(ids[2], {"crop": {"x": .1, "y": .1, "w": .8, "h": .8}})
    changed = publish()
    assert publish.edited == [ids[1], ids[2]]
    assert ids[0] in changed.overrides(ids)


def _remounted(monkeypatch):
    """Every file reports another device number, as after a network volume reconnects."""
    real = os.stat

    def stat(path, *args, **kwargs):
        seen = real(path, *args, **kwargs)
        fields = {name: getattr(seen, name) for name in dir(seen) if name.startswith("st_")}
        return SimpleNamespace(**fields | {"st_dev": seen.st_dev + 1})

    monkeypatch.setattr("export.os", SimpleNamespace(**vars(os) | {"stat": stat}))


def test_reconnecting_the_photo_volume_keeps_finished_edits(chosen_site, tmp_path, monkeypatch):
    rows, publish = chosen_site
    ids = [row["photos"][0]["id"] for row in rows]
    first = publish()
    before = site_selections.candidate_inputs(first, ids)
    _remounted(monkeypatch)
    again = publish()
    assert publish.edited == [] and again.overrides(ids) == first.overrides(ids)
    # Finished choices of whole species are found by the same fingerprints.
    assert site_selections.candidate_inputs(again, ids) == before
    # A replaced original is still noticed, even at the same size and time.
    original = tmp_path / "goose1.jpg"
    times = original.stat()
    replacement = tmp_path / "replacement.jpg"
    replacement.write_bytes(b"Original")
    os.utime(replacement, ns=(times.st_atime_ns, times.st_mtime_ns))
    os.replace(replacement, original)
    publish()
    assert publish.edited == [ids[1]]


def test_cached_edits_still_report_off_focus_photos(chosen_site, monkeypatch):
    rows, publish = chosen_site
    pid = rows[0]["photos"][0]["id"]
    monkeypatch.setattr("publication.edit_suggestions.off_focus_note",
                        lambda db, photo_id: "Full frame kept" if photo_id == pid else None)
    assert publish().review == ["goose0.jpg — Full frame kept"]
    assert publish().review == ["goose0.jpg — Full frame kept"]
    assert publish.edited == []


def test_an_interrupted_publish_keeps_the_edits_it_finished(chosen_site, monkeypatch):
    rows, publish = chosen_site
    ids = [row["photos"][0]["id"] for row in rows]
    explicit = Publication.explicit

    def cancelled(self, pid):
        if pid == ids[2]:
            raise InterruptedError
        return explicit(self, pid)

    monkeypatch.setattr(Publication, "explicit", cancelled)
    with pytest.raises(InterruptedError):
        publish()
    assert publish.edited == ids[:2]
    monkeypatch.setattr(Publication, "explicit", explicit)
    publish()
    assert publish.edited == ids[2:]


def test_finished_edits_are_saved_before_the_run_ends(chosen_site, monkeypatch):
    rows, publish = chosen_site
    monkeypatch.setattr("publication._SAVE_EVERY", 2)
    saved = []
    save = PreparationCache.save

    def count(self):
        saved.append(sum(len(changes["photos"]) for changes in self.pending.values()))
        save(self)

    monkeypatch.setattr(PreparationCache, "save", count)
    publish()
    assert saved == [0, 2, 2, 0]


def test_a_site_reuses_an_edit_prepared_in_highlights(db, chosen_site, tmp_path):
    rows, publish = chosen_site
    [photo] = rows[0]["photos"]
    run = Publication(db, str(tmp_path), db.effective_config(), cache_dir=tmp_path / "cache")
    assert run.prepare_recommendation(rows[0], life=False) == {photo["id"]}
    publish(rows[:1])
    assert publish.edited == []


def test_review_keeps_every_moment_of_an_unmeasured_species(db, frame):
    first, _ = frame("first.jpg", "Canada Goose")
    mate, _ = frame("mate.jpg", "Canada Goose")
    later, _ = frame("later.jpg", "Canada Goose")
    # A score from before Vireo measured detail does not count as measured.
    first.update(is_analyzed=True, subject_detail=None)
    _, review = _settle(db, [first, mate], later)
    [(species, moments)] = review.unmeasured_moments
    assert species == "Canada Goose"
    assert [[p["filename"] for p in m] for m in moments] == [["first.jpg", "mate.jpg"], ["later.jpg"]]
    first.update(subject_detail=40.0)
    assert not _settle(db, [first, mate], later)[1].unmeasured_moments
    first.update(subject_detail=None, empty_subject_mask=True)
    assert not _settle(db, [first, mate], later)[1].unmeasured
