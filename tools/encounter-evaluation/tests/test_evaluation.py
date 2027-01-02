import json
import shutil
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from encounter_eval.algorithms import run_algorithm
from encounter_eval.common import Group, digest, validate_groups, write_json
from encounter_eval.library import FeatureReader, open_library, plan_sessions, prepare, read_bundle
from encounter_eval.runner import evaluate, parameter_trials, tune
from encounter_eval.scoring import score, summarize


def photo(i, species="a", *, second=None, disagreement=False, missing=False):
    def subject(did, taxon, x):
        sources = [{"mode": "exclusive", "model": "m1", "predictions": [{"taxon": taxon, "score": .98}]}]
        if disagreement:
            sources.append({"mode": "exclusive", "model": "m2", "predictions": [{"taxon": "other", "score": .98}]})
        return {"id": did, "detector_model": "megadetector-v6", "detector_confidence": .95,
                "category": "animal", "box_x": x, "box_y": .1, "box_w": .2, "box_h": .2, "sources": sources}
    subjects = [] if missing else [subject(i * 10, species, .1)]
    if second:
        subjects.append(subject(i * 10 + 1, second, .7))
    return {"id": i, "folder_id": 1, "timestamp": (datetime(2026, 1, 1) + timedelta(seconds=i / 10)).isoformat(),
            "filename": f"{i:03}.jpg", "evidence": subjects,
            "species_top5": [] if missing else [(species, .98, "m1")], "species_keys": {species: species}}


def test_species_switch_with_detector_miss_does_not_bridge_runs():
    photos = [photo(i, "a" if i < 6 else "b", missing=i == 5) for i in range(12)]
    groups = run_algorithm("sequence", photos)
    assert groups[0].roster == ("a",)
    assert groups[-1].roster == ("b",)
    assert len(groups) == 2


def test_detector_miss_in_stable_run_is_repaired():
    groups = run_algorithm("sequence", [photo(i, missing=i == 5) for i in range(12)])
    assert len(groups) == 1
    assert groups[0].roster == ("a",)


def test_one_frame_second_species_survives_smoothing():
    groups = run_algorithm("sequence", [photo(i, second="b" if i == 5 else None) for i in range(12)])
    assert [g.roster for g in groups] == [("a",), ("a", "b"), ("a",)]
    assert groups[1].photo_ids == (5,)


def test_source_disagreement_and_unclassified_box_stay_unresolved():
    photos = [photo(i) for i in range(12)]
    photos[5] = photo(5, disagreement=True)
    groups = run_algorithm("sequence", photos)
    assert next(g for g in groups if 5 in g.photo_ids).roster is None
    photos[5] = photo(5, second="b")
    photos[5]["evidence"][1]["sources"] = []
    assert next(g for g in run_algorithm("sequence", photos) if 5 in g.photo_ids).roster is None


def test_two_same_species_subjects_do_not_force_a_boundary():
    groups = run_algorithm("sequence", [photo(i, second="a" if i == 5 else None) for i in range(12)])
    assert len(groups) == 1


def test_missing_context_does_not_manufacture_empty_or_infinite_continuity():
    photos = [photo(i, missing=1 <= i <= 20) for i in range(22)]
    groups = run_algorithm("sequence", photos, {"context_frames": 2})
    assert next(g for g in groups if 10 in g.photo_ids).roster is None
    assert all(g.roster != () for g in groups)


def test_pure_but_wrong_roster_fails_and_partial_tags_do_not_assert_absence():
    photos = [photo(1)]
    answer = {"1": {"taxa": ["a"], "complete": True, "sources": ["manual"]}}
    wrong = summarize(score(photos, answer, [Group((1,), ("b",), "test")]))
    assert wrong["exact_roster_accuracy"] == 0
    assert wrong["counts"]["incorrect_additions"] == 1
    answer["1"]["complete"] = False
    partial = summarize(score(photos, answer, [Group((1,), ("a", "b"), "test")]))
    assert partial["exact_roster_accuracy"] is None
    assert partial["incorrect_additions_per_1000"] is None
    assert partial["counts"]["unverified_additions"] == 1


def test_abstention_and_fragmentation_are_not_free():
    photos = [photo(i) for i in range(10)]
    answers = {str(i): {"taxa": ["a"], "complete": True, "sources": ["manual"]} for i in range(10)}
    good = summarize(score(photos, answers, [Group(tuple(range(10)), ("a",), "test")]))
    fragmented = summarize(score(photos, answers, [Group((i,), ("a",), "test") for i in range(10)]))
    unknown = summarize(score(photos, answers, [Group(tuple(range(10)), None, "test")]))
    assert good["objective"] < fragmented["objective"] < unknown["objective"]
    assert unknown["positive_recall"] == 0


def test_order_and_membership_validation():
    with pytest.raises(ValueError, match="exactly-once"):
        validate_groups([photo(1), photo(2)], [Group((2, 1), ("a",), "test")])


def test_reader_is_read_only_and_hides_labels_before_feature_preparation(library, tmp_path, monkeypatch):
    import config
    from pipeline import load_photo_features

    monkeypatch.setattr(config, "load", lambda: pytest.fail("Mutable config must not be read"))
    conn = open_library(library)
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        conn.execute("DELETE FROM main.photos")
    features = load_photo_features(FeatureReader(conn, 1), photo_ids=list(range(1, 13)), effective_config={})
    assert all(p["confirmed_species"] is None for p in features)
    conn.close()
    manifest = prepare(library, tmp_path / "run")
    bundle = read_bundle(tmp_path / "run", manifest["sessions"][0])
    assert len(bundle["photos"]) == 12
    assert bundle["answers"]["1"]["taxa"] == ["inat:101"]
    assert not bundle["answers"]["1"]["complete"]
    assert "confirmed_species" not in bundle["photos"][0]
    assert "flag" not in bundle["photos"][0]
    assert "answers" not in bundle["photos"][0]
    # "Spotted Redshank" is carried by exactly one taxon in this catalog, so
    # the preferred-name fallback resolves it even unstamped (see #1694).
    assert bundle["photos"][0]["evidence"][0]["sources"][0]["predictions"][0]["taxon"] == "inat:101"


def test_legacy_catalog_without_subject_verdicts_still_loads(library, tmp_path):
    """A catalog captured before ``detections.subject_verdict`` existed is overlaid, not migrated.

    The production floor requires a NULL verdict; a real schema-31 catalog
    has no such column, so ``open_library`` projects it as NULL (no region
    there was ever rejected) through the connection-local view and leaves
    the photographer's file byte-identical.
    """
    from pipeline import load_photo_features

    with sqlite3.connect(library) as writer:
        writer.execute("ALTER TABLE detections DROP COLUMN subject_verdict")
    before = library.read_bytes()
    conn = open_library(library)
    assert "subject_verdict" not in {r["name"] for r in conn.execute("PRAGMA main.table_info(detections)")}
    features = load_photo_features(FeatureReader(conn, 1), photo_ids=list(range(1, 13)), effective_config={})
    assert features[0]["detection_box"]["x"] == pytest.approx(.1)
    assert FeatureReader(conn, 1).get_for_photos([1], 0)[1][0]["id"] == 1
    conn.close()
    manifest = prepare(library, tmp_path / "run")
    bundle = read_bundle(tmp_path / "run", manifest["sessions"][0])
    first = next(p for p in bundle["photos"] if p["id"] == 1)
    assert first["evidence"][0]["sources"][0]["predictions"][0]["taxon"] == "inat:101"
    assert library.read_bytes() == before


def test_nested_crop_does_not_vote_again_or_reveal_saved_answers(library, tmp_path):
    with sqlite3.connect(library) as writer:
        writer.execute("INSERT INTO detections VALUES(100, 1, 'megadetector-v6', 'runtime', .1, .1, .16, .16,"
                       " .3, 'animal', NULL)")
        writer.execute("INSERT INTO predictions VALUES(100, 100, 'Glossy Ibis', NULL, .99, 'model-a',"
                       " 'labels-1', '2026-01-03')")
        writer.execute("CREATE VIEW identified_regions AS SELECT 100 AS detection_id FROM photo_keywords")

    before = library.read_bytes()
    manifest = prepare(library, tmp_path / "run")
    bundle = read_bundle(tmp_path / "run", manifest["sessions"][0])
    first = next(p for p in bundle["photos"] if p["id"] == 1)
    assert [subject["id"] for subject in first["evidence"]] == [1]
    assert [entry[0] for entry in first["species_top5"]] == ["Spotted Redshank"]
    assert library.read_bytes() == before


def test_kept_region_below_floor_reaches_evaluation(library):
    with sqlite3.connect(library) as writer:
        writer.execute("ALTER TABLE detections ADD COLUMN kept_subject INTEGER DEFAULT 0")
        writer.execute("UPDATE detections SET detector_confidence = .12, kept_subject = 1 WHERE id = 1")
    conn = open_library(library)
    try:
        box = FeatureReader(conn, 1).get_for_photos([1], .2)[1][0]
        assert box["confidence"] == .12
        assert box["kept_subject"] == 1
    finally:
        conn.close()


def test_rejected_region_is_excluded_from_features_and_evidence(library, tmp_path):
    """A region the reviewer rejected as background is not evidence, as in production.

    Photo 1 gains a stronger box the reviewer marked ``not_animal`` carrying a
    confident Glossy Ibis: it must not become the detection box, must not
    put the ibis into ``species_top5``, and must not be serialized into the
    experiment's evidence.
    """
    from pipeline import load_photo_features

    with sqlite3.connect(library) as writer:
        writer.execute("INSERT INTO detections VALUES(100, 1, 'megadetector-v6', 'runtime', .6, .1, .3, .3, .99,"
                       " 'animal', 'not_animal')")
        writer.execute("INSERT INTO predictions VALUES(100, 100, 'Glossy Ibis', NULL, .98, 'model-a',"
                       " 'labels-1', '2026-01-03')")
    conn = open_library(library)
    reader = FeatureReader(conn, 1)
    assert [d["id"] for d in reader.get_for_photos([1], 0)[1]] == [1]
    first = load_photo_features(reader, photo_ids=[1], effective_config={})[0]
    assert first["detection_box"]["x"] == pytest.approx(.1)
    assert [entry[0] for entry in first["species_top5"]] == ["Spotted Redshank"]
    conn.close()
    manifest = prepare(library, tmp_path / "run")
    bundle = read_bundle(tmp_path / "run", manifest["sessions"][0])
    first = next(p for p in bundle["photos"] if p["id"] == 1)
    assert [subject["id"] for subject in first["evidence"]] == [1]
    assert {p["taxon"] for s in first["evidence"][0]["sources"] for p in s["predictions"]} == {"inat:101"}


@pytest.mark.parametrize("flag", ["flagged", "picked", "rejected", "none"])
def test_real_loader_blinds_confirmed_flags_without_reading_attribution(library, flag):
    from canonical_schema import create_current_flag_attribution
    from pipeline import load_photo_features, run_triage

    with sqlite3.connect(library) as writer:
        create_current_flag_attribution(writer)
        writer.execute("UPDATE photos SET flag=? WHERE id=1", (flag,))
        writer.execute("""INSERT INTO current_flag_attribution
            (photo_id, workspace_id, flag, description) VALUES(1, 1, ?, 'Photographer decision')""", (flag,))
    before = library.read_bytes()
    conn = open_library(library)
    forbidden = {"current_flag_attribution", "flag_attribution_history", "edit_history", "edit_history_items",
                 "keywords", "photo_keywords"}
    reads = set()

    def authorize(action, table, _column, _database, _trigger):
        if action == sqlite3.SQLITE_READ:
            reads.add(table)
            if table in forbidden:
                return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    try:
        conn.set_authorizer(authorize)
        photos = load_photo_features(FeatureReader(conn, 1), photo_ids=[1], effective_config={})
        assert photos[0]["flag"] == "none"
        assert photos[0]["flag_confirmation_status"] == "unverified"
        assert photos[0]["confirmed_species"] is None
        run_triage([{"photos": photos}])
        assert photos[0]["label"] == "REVIEW"
        assert not reads.intersection(forbidden)
        assert conn.in_transaction
        conn.set_authorizer(None)
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute("UPDATE main.photos SET flag='none' WHERE id=1")
    finally:
        conn.close()
    assert library.read_bytes() == before


def test_new_run_picks_up_label_change_but_retained_inputs_remain_consistent(library, tmp_path):
    first = prepare(library, tmp_path / "first")
    bundle = read_bundle(tmp_path / "first", first["sessions"][0])
    conn = sqlite3.connect(library)
    conn.execute("UPDATE photo_keywords SET keyword_id=2 WHERE photo_id=1")
    conn.commit()
    conn.close()
    second = prepare(library, tmp_path / "second")
    newer = read_bundle(tmp_path / "second", second["sessions"][0])
    assert first["data_digest"] != second["data_digest"]
    assert bundle["photos"] == newer["photos"]
    assert bundle["answers"] != newer["answers"]
    assert read_bundle(tmp_path / "first", first["sessions"][0]) == bundle


def test_source_taxon_ids_preserve_distinct_species_with_the_same_name(library, tmp_path):
    conn = sqlite3.connect(library)
    conn.execute("ALTER TABLE predictions ADD COLUMN source_taxon_id INTEGER")
    conn.execute("ALTER TABLE keywords ADD COLUMN source_taxon_id INTEGER")
    conn.execute("UPDATE keywords SET name='Shared name', source_taxon_id=100+id")
    conn.execute("UPDATE predictions SET species='Shared name',source_taxon_id=100+id WHERE id IN (1,2)")
    conn.execute("UPDATE photo_keywords SET keyword_id=2 WHERE photo_id=2")
    conn.commit()
    conn.close()
    output = tmp_path / "run"
    manifest = prepare(library, output)
    bundle = read_bundle(output, manifest["sessions"][0])
    for photo, expected in zip(bundle["photos"][:2], ("inat:101", "inat:102"), strict=True):
        assert bundle["answers"][str(photo["id"])]["taxa"] == [expected]
        assert photo["species_keys"][photo["species_top5"][0][3]] == expected
        assert photo["evidence"][0]["sources"][0]["predictions"][0]["taxon"] == expected


def test_preserves_unlabeled_neighbors_and_multiple_subject_sources(library, tmp_path):
    conn = sqlite3.connect(library)
    conn.execute("DELETE FROM photo_keywords WHERE photo_id=6")
    conn.execute("INSERT INTO predictions VALUES(100,1,'Glossy Ibis',NULL,.99,'model-b','labels-2','2026-01-03')")
    conn.execute("INSERT INTO predictions VALUES(101,1,'Glossy Ibis',NULL,1,'model-a','stale','2025-01-01')")
    conn.commit()
    conn.close()
    manifest = prepare(library, tmp_path / "run", complete_folders=[1])
    bundle = read_bundle(tmp_path / "run", manifest["sessions"][0])
    assert len(bundle["photos"]) == 12 and "6" not in bundle["answers"]
    sources = bundle["photos"][0]["evidence"][0]["sources"]
    assert {s["model"] for s in sources} == {"model-a", "model-b"}
    assert "stale" not in {s["labels_fingerprint"] for s in sources}
    assert bundle["answers"]["1"]["complete"]


def test_day_and_duplicate_split_membership():
    rows = [{"id": i, "folder_id": i, "folder_path": str(i), "timestamp": day + "T12:00:00",
             "filename": "a.jpg", "file_hash": file_hash}
            for i, day, file_hash in [(1, "2026-01-01", "abc"), (2, "2026-01-02", "abc"), (3, "2026-01-01", None)]]
    sessions = plan_sessions(rows, 42)
    assert len({s["partition"] for s in sessions}) == 1
    assert len({s["partition_key"] for s in sessions}) == 1


def test_split_registry_does_not_reshuffle_and_quarantines_cross_partition_duplicates(library, tmp_path):
    registry = tmp_path / "splits.json"
    write_json(registry, {"seed": 42, "days": {"2026-01-01": "train", "2026-01-02": "test"}})
    conn = sqlite3.connect(library)
    conn.execute("UPDATE photos SET file_hash='duplicate' WHERE id=1")
    conn.execute("UPDATE photos SET file_hash='duplicate',timestamp='2026-01-02T12:00:00' WHERE id=12")
    conn.commit()
    conn.close()
    manifest = prepare(library, tmp_path / "run", split_registry=registry)
    assert manifest["inventory"]["quarantined_day_clusters"] == 1
    assert manifest["sessions"] == []


def test_search_is_deterministic_and_bounded():
    space = {"a": [1, 2, 3], "b": [4, 5]}
    assert parameter_trials(space, "random", 3, 42) == parameter_trials(space, "random", 3, 42)
    assert len(parameter_trials(space, "grid", 100, 42)) == 6
    assert len({digest(t) for t in parameter_trials(space, "random", 100, 42)}) == 6


def test_production_adapter_baseline_prefers_winning_identity_over_shared_display_name():
    top5 = [("Shared", .9, "m1", "inat:200"), ("Shared", .2, "m1", "inat:201")]
    photos = [{"id": i, "folder_id": 1, "filename": f"{i:03}.jpg",
               "timestamp": (datetime(2026, 1, 1) + timedelta(seconds=i / 10)).isoformat(),
               "evidence": [], "species_top5": top5,
               "species_keys": {"inat:200": "inat:200", "inat:201": "inat:201"}}
              for i in range(3)]
    groups = run_algorithm("production", photos)
    assert [g.roster for g in groups] == [("inat:200",)]


def test_production_adapter_uses_actual_loader_and_grouping(library, tmp_path):
    from encounters import segment_encounters
    from pipeline import load_photo_features

    output = tmp_path / "run"
    manifest = prepare(library, output)
    bundle = read_bundle(output, manifest["sessions"][0])
    conn = open_library(library)
    raw = load_photo_features(FeatureReader(conn, 1), photo_ids=list(range(1, 13)),
                              config=manifest["config"], effective_config=manifest["config"])
    conn.close()
    actual = segment_encounters(raw, manifest["grouping_config"])
    adapted = run_algorithm("production", bundle["photos"], grouping_config=manifest["grouping_config"])
    assert [g.photo_ids for g in adapted] == [tuple(p["id"] for p in g["photos"]) for g in actual]


def test_trial_cache_and_tuning_never_score_test_partition(library, tmp_path, monkeypatch):
    output = tmp_path / "run"
    manifest = prepare(library, output)
    entry = manifest["sessions"][0]
    manifest["sessions"] = [{**entry, "partition": "train"}, {**entry, "partition": "development"},
                            {**entry, "partition": "test", "path": "must-not-read.json"}]
    result, trials = tune(output, manifest, trials=2, seconds=60, min_coverage=0)
    assert not result["test_partition_evaluated"]
    assert all(r["partition"] != "test" for r in trials)
    assert result["winner"]
    previous = evaluate(output, manifest, "sequence", {}, "train")
    monkeypatch.setattr("encounter_eval.runner.run_algorithm", lambda *args: pytest.fail("Cached trial reran"))
    assert evaluate(output, manifest, "sequence", {}, "train") == previous


def test_report_escapes_labels_and_filenames(library, tmp_path):
    from encounter_eval.report import write_report

    conn = sqlite3.connect(library)
    conn.execute("UPDATE photos SET filename='<script>alert(1)</script>.jpg' WHERE id=6")
    conn.commit()
    conn.close()
    output = tmp_path / "run"
    manifest = prepare(library, output)
    baseline = evaluate(output, manifest, "production", {}, "all")
    candidate = evaluate(output, manifest, "sequence", {}, "all")
    write_report(output, manifest, [baseline, candidate], candidate=candidate)
    report = (output / "report.html").read_text()
    assert "<script>" not in report
    assert "&lt;script&gt;" in report


def test_cli_complete_comparison_and_resume(library, tmp_path, capsys):
    from encounter_eval.cli import main

    output = tmp_path / "run"
    assert main(["compare", "--db", str(library), "--output", str(output), "--partition", "all"]) == 0
    assert (output / "report.html").is_file()
    assert main(["compare", "--resume", str(output), "--partition", "all"]) == 0
    manifest = json.loads((output / "manifest.json").read_text())
    manifest["code"]["source_digest"] = "modified"
    write_json(output / "manifest.json", manifest)
    assert main(["compare", "--resume", str(output), "--partition", "all"]) == 2
    assert "Source/environment changed" in capsys.readouterr().err


def test_prepared_manifest_can_resume_before_cli_postprocessing(library, tmp_path):
    from encounter_eval.cli import main

    output = tmp_path / "run"
    prepared = prepare(library, output)
    saved = json.loads((output / "manifest.json").read_text())
    assert saved == prepared
    assert saved["code"]["source_digest"]
    assert main(["compare", "--resume", str(output), "--partition", "all"]) == 0
    assert (output / "report.html").is_file()


@pytest.mark.parametrize("size", [30, 100, 256])
@pytest.mark.parametrize("seed", [0, 42])
def test_growing_random_budget_preserves_prior_trials(size, seed):
    space = {"a": list(range(size))}
    previous = []
    for budget in (19, 22, 31, size + 1):
        trials = parameter_trials(space, "random", budget, seed)
        assert trials[:len(previous)] == previous
        assert len({digest(t) for t in trials}) == min(size, budget)
        previous = trials


def test_detector_run_reads_follow_each_loaded_session(library):
    from pipeline import load_photo_features

    conn = open_library(library)
    try:
        reader = FeatureReader(conn, 1)
        load_photo_features(reader, photo_ids=[1, 6], effective_config={})
        # Includes a completed zero-box run, but excludes other sessions.
        assert reader.model_runs.get_detector_run_photo_ids("megadetector-v6") == {1, 6}
        load_photo_features(reader, photo_ids=[7, 12], effective_config={})
        assert reader.model_runs.get_detector_run_photo_ids("megadetector-v6") == {7, 12}
        assert reader.model_runs.get_detector_run_photo_ids("megadetector-v6", photo_ids=[7, 1]) == {7}
        assert reader.model_runs.get_detector_run_photo_ids("another-detector") == set()
    finally:
        conn.close()


@pytest.mark.parametrize(("model", "fingerprint", "source_id", "expected"), [
    ("custom-model", "custom", None, "name:unknown custom label"),
    ("custom-model", "tol", None, "inat:102"),
    ("iNat21", "custom", None, "inat:102"),
    ("custom-model", "custom", 101, "inat:101"),
])
def test_raw_predictions_share_production_identity_policy(library, tmp_path, model, fingerprint, source_id, expected):
    conn = sqlite3.connect(library)
    conn.execute("ALTER TABLE predictions ADD COLUMN source_taxon_id INTEGER")
    conn.execute("""UPDATE predictions SET species='Unknown custom label',
        scientific_name='Plegadis falcinellus', classifier_model=?, labels_fingerprint=?, source_taxon_id=?
        WHERE id=1""", (model, fingerprint, source_id))
    conn.commit()
    conn.close()
    output = tmp_path / "run"
    manifest = prepare(library, output)
    first = read_bundle(output, manifest["sessions"][0])["photos"][0]
    assert first["evidence"][0]["sources"][0]["predictions"][0]["taxon"] == expected
    entry = first["species_top5"][0]
    assert first["species_keys"][entry[3]] == expected


@pytest.mark.parametrize("ambiguous", [False, True])
def test_keyword_alias_cannot_resolve_untrusted_prediction_name(library, tmp_path, ambiguous):
    """A `keywords` row naming a taxon must never make an untrusted
    prediction name resolve to it.

    Both parametrizations put the name beyond the resolver's own reach and
    then check the keyword alias does not sneak it back in. `ambiguous=True`
    uses a stamped index that recorded the collision; `ambiguous=False` uses
    an unstamped catalog where a second taxon carries the same preferred
    name, which is the case #1694's fallback deliberately still refuses.
    Without that second taxon the unstamped half would resolve on the
    preferred name alone and stop testing the alias at all.
    """
    from taxonomy import COMMON_NAME_IDENTITY_VERSION

    conn = sqlite3.connect(library)
    if ambiguous:
        conn.execute("INSERT INTO db_meta VALUES('common_name_identity_version', ?)", (str(COMMON_NAME_IDENTITY_VERSION),))
        conn.execute("INSERT INTO db_meta VALUES('ambiguous_common_names', ?)", (json.dumps(["spotted redshank", "glossy ibis"]),))
    else:
        conn.execute("INSERT INTO taxa VALUES(3,103,'Tringa totanus','Spotted Redshank','species')")
        conn.execute("INSERT INTO taxa VALUES(4,104,'Plegadis chihi','Glossy Ibis','species')")
    conn.commit()
    conn.close()
    output = tmp_path / "run"
    manifest = prepare(library, output)
    bundle = read_bundle(output, manifest["sessions"][0])
    first = bundle["photos"][0]
    assert bundle["answers"]["1"]["taxa"] == ["inat:101"]
    assert first["evidence"][0]["sources"][0]["predictions"][0]["taxon"] == "name:spotted redshank"
    entry = first["species_top5"][0]
    assert first["species_keys"][entry[3]] == "name:spotted redshank"
    for algorithm in ("production", "sequence"):
        result = evaluate(output, manifest, algorithm, {}, "all")
        assert result["metrics"]["positive_recall"] == 0


def test_independent_tuning_only_searches_effective_default_parameters(library, tmp_path):
    output = tmp_path / "run"
    manifest = prepare(library, output)
    entry = manifest["sessions"][0]
    manifest["sessions"] = [{**entry, "partition": partition} for partition in ("train", "development")]
    result, evaluations = tune(output, manifest, algorithm="independent", trials=50, seconds=60, min_coverage=0)
    trained = [r for r in evaluations if r["algorithm"] == "independent" and r["partition"] == "train"]
    assert result["completed_trials"] == len(trained) == 12
    assert set(result["search_space"]) == {"confidence", "margin"}
    assert all(set(r["params"]) == {"confidence", "margin"} for r in trained)
    assert len({(r["params"]["confidence"], r["params"]["margin"]) for r in trained}) == 12


def test_default_split_registry_is_scoped_to_library_and_workspace(library, tmp_path):
    other_library = tmp_path / "other.db"
    shutil.copy2(library, other_library)
    first = prepare(library, tmp_path / "first")
    registry_path = Path(first["split_registry_path"])
    registry = json.loads(registry_path.read_text())
    registry["days"]["2026-01-01"] = "quarantined"
    write_json(registry_path, registry)
    repeated = prepare(library, tmp_path / "repeated", workspace=1)
    assert repeated["split_registry_path"] == first["split_registry_path"]
    assert repeated["sessions"] == []
    other = prepare(other_library, tmp_path / "other")
    assert other["sessions"]
    conn = sqlite3.connect(library)
    conn.execute("INSERT INTO workspaces VALUES(2, 'Another workspace')")
    conn.execute("INSERT INTO workspace_folders VALUES(2, 1)")
    conn.commit()
    conn.close()
    workspace = prepare(library, tmp_path / "workspace", workspace=2)
    assert workspace["sessions"]
    assert len({m["split_registry_path"] for m in (first, other, workspace)}) == 3
    assert json.loads(registry_path.read_text())["days"]["2026-01-01"] == "quarantined"


@pytest.mark.parametrize("has_subject_tables", [False, True])
def test_subject_analysis_compatibility_keeps_library_unchanged(library, has_subject_tables):
    from pipeline import load_photo_features

    if has_subject_tables:
        with sqlite3.connect(library) as conn:
            conn.executescript("""
                CREATE TABLE detection_subjects(detection_id INTEGER, crop TEXT,
                    quality_score REAL, exposure_ev REAL);
                INSERT INTO subject_candidates(detection_id, classifier_model, labels_fingerprint,
                    detector_category, promoted) VALUES(100, 'reviewer', 'labels-1', 'person', 1);
                CREATE TABLE photo_subject_choices(photo_id INTEGER, detection_id INTEGER);
                INSERT INTO detections VALUES(100, 1, 'megadetector-v6', 'runtime',
                    .6, .1, .2, .2, .7, 'animal', NULL);
                INSERT INTO detection_subjects VALUES(100, '{"x":0.5,"y":0,"w":0.4,"h":0.4}', .8, .5);
                INSERT INTO photo_subject_choices VALUES(1, 100);
            """)
    before = library.read_bytes()
    conn = open_library(library)
    try:
        assert conn.execute("SELECT COUNT(*) FROM subject_candidates").fetchone()[0] == int(has_subject_tables)
        reader = FeatureReader(conn, 1)
        features = load_photo_features(reader, photo_ids=[1], effective_config={})
        subject = features[0]["subjects"][0]
        assert subject["is_primary"]
        assert subject["detection_id"] == (100 if has_subject_tables else 1)
        assert subject["quality_score"] == (.8 if has_subject_tables else None)
        assert subject["exposure_ev"] == (.5 if has_subject_tables else None)
        assert reader.get_detections_for_photos([1], .2)[1][0]["id"] == subject["detection_id"]
    finally:
        conn.close()
    assert library.read_bytes() == before


@pytest.mark.parametrize("score_schema", ["absent", "legacy", "without_background", "current"])
def test_match_score_compatibility_preserves_subject_order_without_source_writes(library, score_schema):
    with sqlite3.connect(library) as conn:
        conn.execute("""INSERT INTO detections VALUES(100, 1, 'megadetector-v6', 'runtime',
                        .6, .1, .2, .2, .7, 'animal', NULL)""")
        if score_schema != "absent":
            columns = "detection_id INTEGER, max_match_score REAL, run_at TEXT"
            if score_schema != "legacy":
                columns += ", score_kind TEXT"
            if score_schema == "current":
                columns += ", background_score REAL"
            conn.execute(f"CREATE TABLE classifier_match_scores({columns})")
            # Same-time runs must use the newest rowid: the older .99 score
            # must not outrank the newer .1 score for detection 1.
            for detection, match_score in [(1, .99), (1, .1), (100, .9)]:
                values = [detection, match_score, "2026-01-02"]
                if score_schema != "legacy":
                    values.append("cosine")
                if score_schema == "current":
                    values.append(0.)
                conn.execute(f"INSERT INTO classifier_match_scores VALUES({','.join('?' for _ in values)})", values)
    before = library.read_bytes()
    conn = open_library(library)
    try:
        detections = FeatureReader(conn, 1).get_detections_for_photos([1], .2)[1]
        assert detections[0]["id"] == (1 if score_schema == "absent" else 100)
        if score_schema != "absent":
            assert [row["max_match_score"] for row in conn.execute(
                "SELECT * FROM classifier_match_scores ORDER BY rowid"
            )] == [.99, .1, .9]
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute("DELETE FROM main.photos")
    finally:
        conn.close()
    assert library.read_bytes() == before


@pytest.mark.parametrize("canonical_view", [False, True])
def test_reader_includes_photo_grants_without_siblings_or_source_writes(library, tmp_path, canonical_view):
    conn = sqlite3.connect(library)
    conn.executescript("""
        INSERT INTO workspaces VALUES(2, 'Granted photo');
        CREATE TABLE workspace_photos(workspace_id INTEGER, photo_id INTEGER);
        INSERT INTO workspace_photos VALUES(2, 1);
    """)
    if canonical_view:
        conn.executescript("""
            CREATE VIEW photo_workspace_visibility AS
            SELECT p.id AS photo_id, p.folder_id, wf.workspace_id FROM photos p
            JOIN workspace_folders wf ON wf.folder_id = p.folder_id
            UNION SELECT p.id, p.folder_id, wp.workspace_id FROM photos p
            JOIN workspace_photos wp ON wp.photo_id = p.id;
        """)
    conn.close()
    before = library.read_bytes()
    manifest = prepare(library, tmp_path / 'granted', workspace=2)
    bundle = read_bundle(tmp_path / 'granted', manifest['sessions'][0])
    assert [p['id'] for p in bundle['photos']] == [1]
    assert set(bundle['answers']) == {'1'}
    assert bundle['answers']['1']['taxa'] == ['inat:101']
    assert library.read_bytes() == before


@pytest.mark.parametrize("has_grants_table", [False, True])
def test_grant_table_compatibility_preserves_main_catalog(library, has_grants_table):
    from pipeline import load_photo_features

    with sqlite3.connect(library) as source:
        source.execute("INSERT INTO workspaces VALUES(2, 'Photo-only workspace')")
        if has_grants_table:
            source.executescript("""
                CREATE TABLE workspace_photos(workspace_id INTEGER, photo_id INTEGER);
                INSERT INTO workspace_photos VALUES(2, 1);
            """)
    before = library.read_bytes()
    conn = open_library(library)
    try:
        assert [tuple(row) for row in conn.execute(
            "SELECT workspace_id, photo_id FROM workspace_photos"
        )] == ([(2, 1)] if has_grants_table else [])
        temporary = conn.execute(
            "SELECT type FROM sqlite_temp_master WHERE name = 'workspace_photos'"
        ).fetchone()
        assert (temporary is None) == has_grants_table
        assert bool(conn.execute("PRAGMA main.table_info(workspace_photos)").fetchone()) == has_grants_table
        features = load_photo_features(FeatureReader(conn, 2), photo_ids=[1], effective_config={})
        assert [photo["id"] for photo in features] == ([1] if has_grants_table else [])
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute("UPDATE main.photos SET filename = filename")
    finally:
        conn.close()
    assert library.read_bytes() == before


def test_verified_name_refresh_unifies_sources_and_reference_labels(library, tmp_path):
    from taxonomy import refresh_common_name_index

    conn = sqlite3.connect(library)
    conn.execute("CREATE TABLE taxa_common_names(taxon_id, name, locale, UNIQUE(taxon_id,name,locale))")
    conn.execute("UPDATE predictions SET classifier_model='BioCLIP-2.5'")
    conn.execute("""INSERT INTO predictions VALUES
        (100,1,'Spotted Redshank','Tringa erythropus',.99,'iNat21','tol','2026-01-02')""")
    entries = {
        name.lower(): {'taxon_id': tid, 'scientific_name': sci, 'common_name': name, 'rank': 'species'}
        for tid, name, sci in [(101, 'Spotted Redshank', 'Tringa erythropus'),
                               (102, 'Glossy Ibis', 'Plegadis falcinellus')]
    }
    with conn:
        refresh_common_name_index(conn, {
            'source': 'iNaturalist DWCA', 'common_name_identity_version': 1,
            'ambiguous_common_names': [], 'taxa_by_common': entries,
            'taxa_by_scientific': {e['scientific_name'].lower(): e for e in entries.values()},
        })
    conn.close()
    output = tmp_path / 'run'
    manifest = prepare(library, output)
    bundle = read_bundle(output, manifest['sessions'][0])
    first = bundle['photos'][0]
    assert bundle['answers']['1']['taxa'] == ['inat:101']
    assert {p['taxon'] for s in first['evidence'][0]['sources'] for p in s['predictions']} == {'inat:101'}
    for algorithm in ('production', 'independent', 'sequence'):
        groups = run_algorithm(algorithm, bundle['photos'], grouping_config=manifest['grouping_config'])
        assert groups[0].roster == ('inat:101',)


def test_capture_date_selects_whole_sessions_without_changing_splits(library, tmp_path):
    import sqlite3

    with sqlite3.connect(library) as conn:
        conn.execute("INSERT INTO photos(id,folder_id,filename,timestamp,file_hash) VALUES(13,1,'next-day.jpg','2026-01-02T12:00:00','duplicate')")
        conn.execute("UPDATE photos SET file_hash='duplicate' WHERE id=1")
        conn.execute("INSERT INTO photo_keywords VALUES(13,1,'manual')")
    registry = tmp_path/'splits.json'
    # The cross-date duplicate must preserve existing held-out membership even
    # when the requested day's photos are the only materialized session.
    registry.write_text(json.dumps({'seed':42, 'days':{'2026-01-02':'test'}}))
    manifest = prepare(library, tmp_path/'dated', capture_date='2026-01-01', split_registry=registry)
    assert manifest['capture_date'] == '2026-01-01'
    assert len(manifest['sessions']) == 1
    assert manifest['sessions'][0]['partition'] == 'test'
    assert manifest['sessions'][0]['photo_count'] == 12
    assert manifest['inventory']['workspace_photos'] == 13
    assert json.loads(registry.read_text())['days']['2026-01-01'] == 'test'
    bundle = read_bundle(tmp_path/'dated', manifest['sessions'][0])
    assert {p['id'] for p in bundle['photos']} == set(range(1,13))
    empty = prepare(library, tmp_path/'empty-date', capture_date='2026-01-03', split_registry=registry)
    assert empty['sessions'] == []
    with pytest.raises(ValueError):
        prepare(library, tmp_path/'invalid-date', capture_date='2026-99-99')


def test_feature_reader_pipeline_repository_preserves_read_only_label_boundary():
    from photo_visibility_schema import create_photo_visibility_schema
    from repositories.pipeline_features import PIPELINE_PHOTO_COLS

    columns = [part.strip().removeprefix("p.") for part in PIPELINE_PHOTO_COLS.split(",")]
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("CREATE TABLE photos (" + ",".join(
            "id INTEGER PRIMARY KEY" if column == "id" else column for column in columns
        ) + ")")
        conn.execute("CREATE TABLE workspace_folders(workspace_id INTEGER, folder_id INTEGER, is_root INTEGER)")
        create_photo_visibility_schema(conn)
        conn.executescript("""
            CREATE TABLE keywords(id INTEGER, name TEXT);
            CREATE TABLE photo_keywords(photo_id INTEGER, keyword_id INTEGER);
            INSERT INTO photos(id, folder_id, filename) VALUES
                (1, 10, 'invented.jpg'), (2, 20, 'other.jpg'), (3, 20, 'shared.jpg');
            INSERT INTO workspace_folders VALUES(1, 10, 1), (2, 20, 1);
            INSERT INTO workspace_photos(workspace_id, photo_id) VALUES(1, 3);
            INSERT INTO keywords VALUES(1, 'held-out label');
            INSERT INTO photo_keywords VALUES(1, 1);
        """)
        conn.execute("BEGIN")
        reads = set()
        writes = {sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE,
                  sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_DROP_TABLE}

        def authorize(action, table, _column, database, _trigger):
            if action == sqlite3.SQLITE_READ:
                reads.add(table)
                if table in {"keywords", "photo_keywords"}:
                    return sqlite3.SQLITE_DENY
            if action in writes and database == "main":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        conn.set_authorizer(authorize)
        reader = FeatureReader(conn, 1)
        features = reader.pipeline_features
        assert features is not reader.pipeline_features
        assert features.conn is conn
        features.stage_scope_photo_ids([1, 1, 2, 3])
        assert [row["id"] for row in features.feature_rows(1, scoped=True)] == [1, 3]
        features.stage_scope_photo_ids([2])
        assert features.feature_rows(1, scoped=True) == []
        assert [row["id"] for row in features.feature_rows(1, scoped=False)] == [1, 3]
        assert reader.get_species_keywords_for_photos([1], include_identities=True) == {}
        assert not reads.intersection({"keywords", "photo_keywords"})
        assert conn.in_transaction  # TEMP staging did not commit the read snapshot.
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute("UPDATE photos SET filename='forbidden' WHERE id=1")
        conn.set_authorizer(None)
        assert conn.execute("SELECT filename FROM photos WHERE id=1").fetchone()[0] == "invented.jpg"
    finally:
        conn.close()


@pytest.mark.parametrize("has_provenance", [False, True])
def test_readiness_provenance_overlays_preserve_current_evidence_and_read_only_source(library, tmp_path, has_provenance):
    from cache_identity import detector_input
    from pipeline import load_photo_features, run_triage

    mask = tmp_path / "existing-mask.png"
    mask.write_bytes(b"invented mask artifact")
    exif = {"MakerNotes": {"AFImageWidth": 100, "AFImageHeight": 100, "AFAreaXPosition": 25, "AFAreaYPosition": 50}}
    focus = [.25, .5, 0., 0.]
    input_fingerprint = detector_input("a" * 64, focus)[1]
    if has_provenance:
        with sqlite3.connect(library) as writer:
            writer.executescript("""
                ALTER TABLE photos ADD COLUMN exif_data;
                ALTER TABLE photos ADD COLUMN companion_path;
                ALTER TABLE photos ADD COLUMN active_mask_variant;
                ALTER TABLE photos ADD COLUMN quality_input_recipe;
                ALTER TABLE photos ADD COLUMN file_size;
                ALTER TABLE photos ADD COLUMN file_mtime;
                ALTER TABLE photos ADD COLUMN segmentation_miss;
                ALTER TABLE detector_runs ADD COLUMN input_fingerprint;
                ALTER TABLE detector_runs ADD COLUMN blank_frame;
                CREATE TABLE subject_focus(detection_id, af, sharp, continuity);
                INSERT INTO subject_focus VALUES(1, 4, 0, 0);
                CREATE TABLE photo_masks(photo_id, variant, path, detector_model,
                    prompt_x, prompt_y, prompt_w, prompt_h, subject_size);
            """)
            writer.execute("UPDATE photos SET exif_data=?, file_hash=?, mask_path=?, active_mask_variant='sam2-small' "
                           "WHERE id=1", (json.dumps(exif), "a" * 64, str(mask)))
            writer.execute("UPDATE detector_runs SET input_fingerprint=? WHERE photo_id=1", (input_fingerprint,))
            writer.execute("INSERT INTO photo_masks VALUES(1,'sam2-small',?,'megadetector-v6',.1,.1,.4,.4,.2)",
                           (str(mask),))
    before = library.read_bytes()
    conn = open_library(library)
    try:
        reader = FeatureReader(conn, 1)
        evidence = next(row for row in reader.pipeline_features.analysis_provenance_rows(1, scoped=False)
                        if row["id"] == 1)
        assert evidence["input_fingerprint"] == (input_fingerprint if has_provenance else None)
        assert evidence["stored_mask_path"] == (str(mask) if has_provenance else None)
        assert (json.loads(evidence["focus_area"]) if evidence["focus_area"] else None) == (focus if has_provenance else None)
        assert [row[0] for row in conn.execute("SELECT af FROM subject_focus")] == ([4] if has_provenance else [])
        if has_provenance:
            shadowed = {row[0] for row in conn.execute("SELECT name FROM sqlite_temp_master")}
            assert not shadowed.intersection({"photos", "detector_runs", "photo_masks", "subject_focus"})
        photos = load_photo_features(reader, photo_ids=[1], effective_config={})
        if has_provenance:
            assert photos[0]["analysis_provenance"]["detection"]["current"] is True
            assert photos[0]["analysis_provenance"]["segmentation"]["current"] is True
        run_triage([{"photos": photos}])
        assert photos[0]["label"] == "REVIEW"  # required quality measurements remain unavailable
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute("UPDATE main.photos SET filename='forbidden' WHERE id=1")
    finally:
        conn.close()
    assert library.read_bytes() == before
