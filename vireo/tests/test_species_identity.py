import json
import re
import shutil
import subprocess
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest
from classifier import Classifier
from classifier_cache import _ordered_labels_identity
from computation_cache import CacheFormatError, _validate_candidate_taxonomy, classifier_runtime_fingerprint
from db import Database
from embedding_cache import canonicalize_labels
from keyword_normalization import keyword_match_key
from labels import SpeciesLabels, fetch_species_list, load_merged_labels, read_label_file, save_labels
from labels_fingerprint import compute_full_fingerprint
from pipeline import load_photo_features, normalize_cached_species
from services import detection_store, keyword_tagging, photo_ingest, review_decisions, workspace_folders
from species_identity import (
    PREDICTION_TAXONOMY_COLUMNS,
    SpeciesResolver,
    resolved_prediction_taxonomy,
    stored_taxonomy_evidence_sql,
    stored_taxonomy_is_evidence,
)
from species_identity_repair import apply_repairs, plan_repairs
from taxonomy import Taxonomy

# ``species-conflicts.js`` reads the results as ``state.pipelineResults``, through
# the ``state`` object and two helpers that live in ``pipeline-review/state.js``
# and are not loaded when the tests here extract and run a slice of the module
# under bare Node. Prepend a matching set so the extracted slice sees the same
# contract.
_SPECIES_CONFLICT_SHIM = (
    "var state = {pipelineResults: pipelineResults};\n"
    "function requireReviewValue(v) {"
    " if (v == null) throw new Error('review value missing'); return v; }\n"
    "function currentReviewResults() {"
    " return requireReviewValue(state.pipelineResults); }\n"
)


def _review_module(name):
    """A Pipeline Review ES module's source with its ``export`` keywords
    removed, so a slice of it runs as a plain script."""
    source = (Path(__file__).parents[1] / "static/pipeline-review" / name).read_text(encoding="utf-8")
    return re.sub(r"(^|\*/ )export (?=(?:async\s+)?function|const |let |var |class )",
                  r"\1", source, flags=re.MULTILINE)


RED = {"taxon_id": 18976, "scientific_name": "Amazona viridigenalis",
       "common_name": "Red-crowned Parrot", "rank": "species"}
BROWED = {"taxon_id": 18997, "scientific_name": "Amazona rhodocorytha",
          "common_name": "Red-browed Parrot", "rank": "species"}
LILAC = {"taxon_id": 18993, "scientific_name": "Amazona finschi",
         "common_name": "Lilac-crowned Parrot", "rank": "species"}


@pytest.fixture
def taxonomy(tmp_path):
    entries = []
    for source in (RED, BROWED, LILAC):
        entries.append({**source, "lineage_names": ["Animalia", "Aves", "Amazona", source["scientific_name"]],
                        "lineage_ranks": ["kingdom", "class", "genus", "species"]})
    by_sci = {e["scientific_name"].lower(): e for e in entries}
    by_common = {e["common_name"].lower(): e for e in entries}
    by_common["red-crowned amazon"] = entries[1]  # Actual broken DWCA mapping.
    by_common["lilac-crowned amazon"] = entries[2]
    path = tmp_path / "taxonomy.json"
    path.write_text(json.dumps({"taxa_by_common": by_common, "taxa_by_scientific": by_sci}))
    return Taxonomy(path)


@pytest.fixture
def db(tmp_path):
    database = Database(str(tmp_path / "photos.db"))
    for entry in (RED, BROWED, LILAC):
        database.conn.execute(
            "INSERT INTO taxa (inat_id, name, common_name, rank) VALUES (?, ?, ?, ?)",
            (entry["taxon_id"], entry["scientific_name"], entry["common_name"], entry["rank"]),
        )
    database.meta.set("common_name_identity_version", "1")
    database.commit()
    database.conn.commit()
    yield database
    database.close()


def _identity_rows():
    votes_red = json.dumps({"Red-crowned Parrot": 3, "Lilac-crowned Parrot": 1})
    votes_lilac = json.dumps({"Red-crowned Parrot": 1, "Lilac-crowned Parrot": 3})
    custom = {"species": "Red-crowned Parrot", "classifier_model": "BioCLIP-2", "labels_fingerprint": "abc"}
    return [
        custom,
        {**custom, "scientific_name": "Amazona finschi"},
        {**custom, "scientific_name": "Amazona finschi", "labels_fingerprint": "tol"},
        {**custom, "scientific_name": "Amazona finschi", "classifier_model": "iNat21"},
        {**custom, "model": "iNat21", "classifier_model": None, "scientific_name": "Amazona finschi"},
        {**custom, "source_taxon_id": LILAC["taxon_id"], "scientific_name": "Amazona finschi"},
        {**custom, "source_taxon_id": BROWED["taxon_id"]},
        {**custom, "group_id": "burst", "individual": votes_red},
        {**custom, "group_id": "burst", "individual": votes_lilac},
        # Votes count only on a grouped row.
        {**custom, "group_id": None, "individual": votes_lilac},
        {**custom, "group_id": "burst", "individual": None},
        {**custom, "group_id": "burst", "individual": "not json"},
        # Parsed votes are not hashable: resolved without the cache, and ignored.
        {**custom, "group_id": "burst", "individual": {"Lilac-crowned Parrot": 3}},
        {"species": "Lilac-crowned Parrot (Amazona finschi)", "classifier_model": "BioCLIP-2"},
        {"species": "Unknown warbler", "classifier_model": "BioCLIP-2"},
        {"species": None, "classifier_model": None},
        {"species": "", "group_id": "burst", "individual": votes_red},
    ]


def test_resolver_cache_answers_as_a_fresh_resolver_does(db):
    """Rows that share a label keep their own source, model and burst votes."""
    rows = _identity_rows()
    shared = SpeciesResolver(db=db)
    for row in rows + rows[::-1]:
        fresh = SpeciesResolver(db=db)
        assert shared.prediction(row) == fresh.prediction(row), row
        assert shared.consensus(row) == fresh.consensus(row), row
    assert shared.consensus(rows[7]).display_name == "Red-crowned Parrot"
    assert shared.consensus(rows[8]).display_name == "Lilac-crowned Parrot"
    assert shared.consensus(rows[9]).display_name == "Red-crowned Parrot"
    assert shared.consensus(rows[12]).display_name == "Red-crowned Parrot"


def test_resolver_resolves_each_distinct_label_once(db):
    """Review resolves every row of its queue; rows repeat a few labels."""
    rows = _identity_rows()
    resolver = SpeciesResolver(db=db)
    for row in rows:
        resolver.prediction(row)
        resolver.consensus(row)
    with patch.object(SpeciesResolver, "resolve", side_effect=AssertionError("resolved again")):
        for _ in range(3):
            for index, row in enumerate(rows):
                if index == 12:
                    continue  # unhashable votes are never cached
                resolver.prediction(row)
                resolver.consensus(row)


def test_resolver_reads_database_rows(db):
    db.conn.execute("CREATE TEMP TABLE identity_rows (species, scientific_name, source_taxon_id,"
                    " classifier_model, labels_fingerprint, group_id, individual)")
    db.conn.execute("INSERT INTO identity_rows VALUES (?, ?, ?, ?, ?, ?, ?)", (
        "Red-crowned Parrot", None, None, "BioCLIP-2", "abc", "burst",
        json.dumps({"Lilac-crowned Parrot": 2, "Red-crowned Parrot": 1}),
    ))
    row = db.conn.execute("SELECT * FROM identity_rows").fetchone()
    resolver = SpeciesResolver(db=db)
    assert resolver.prediction(row).display_name == "Red-crowned Parrot"
    assert resolver.consensus(row).display_name == "Lilac-crowned Parrot"
    assert resolver.consensus(row) == SpeciesResolver(db=db).consensus(dict(row))


def test_corrects_bad_alias_without_merging_red_browed_species(taxonomy):
    resolver = SpeciesResolver(taxonomy=taxonomy)
    assert resolver.resolve("Red-crowned Amazon").key == resolver.resolve("Red-crowned Parrot").key
    assert taxonomy.relationship("Red-crowned Amazon", "Red-crowned Parrot") == "same"
    assert resolver.resolve("Red-browed Parrot").key != resolver.resolve("Red-crowned Parrot").key
    assert resolver.resolve("Red-crowned Amazon", scientific_name=BROWED["scientific_name"]).taxon_id == 18997
    assert resolver.resolve("Lilac-crowned Amazon").key == resolver.resolve("Lilac-crowned Parrot").key
    assert resolver.resolve("Lilac-crowned × Red-crowned Amazon").taxon_id is None


def test_source_identity_survives_fetch_save_merge_and_classifier(tmp_path, monkeypatch, taxonomy, db):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path / "labels"))
    payload = {"total_results": 1, "results": [{"taxon": {
        "id": RED["taxon_id"], "name": RED["scientific_name"],
        "preferred_common_name": "Red-crowned Amazon", "rank": "species",
    }}]}
    with patch("labels.urllib.request.urlopen") as request:
        request.return_value.__enter__.return_value.read.return_value = json.dumps(payload).encode()
        fetched = fetch_species_list(14, ["birds"])
    path = save_labels("California birds", 14, "California", ["birds"], fetched)
    labels = load_merged_labels([{"labels_file": path}])
    assert labels == ["Red-crowned Amazon"]
    assert labels.identities[labels[0]]["taxon_id"] == 18976
    classifier = Classifier.__new__(Classifier)
    classifier._classes = canonicalize_labels(labels)
    classifier._label_identities = labels.identities
    prediction = classifier._build_custom_results(np.array([0.9]), 0.1)[0]
    assert prediction["species"] == "Red-crowned Amazon"
    assert prediction["taxonomy"]["scientific_name"] == RED["scientific_name"]
    from classify_job.store_predictions import _prediction_taxonomy
    enriched = _prediction_taxonomy(taxonomy, prediction["species"], prediction["taxonomy"])
    assert enriched["taxon_id"] == 18976
    assert enriched["class"] == "Aves"
    assert enriched["scientific_name"] == RED["scientific_name"]
    _, det = _photo(db, tmp_path)
    db.predictions.add(det, prediction["species"], .9, "BioCLIP-2.5",
                      labels_fingerprint=compute_full_fingerprint(labels)[:12], taxonomy=enriched)
    db.commit()
    stored = detection_store.get_predictions_for_detection(db, det, min_classifier_conf=0)[0]
    from classify_job import _cached_prediction_taxonomy
    assert _cached_prediction_taxonomy(stored)["taxon_id"] == 18976
    assert SpeciesResolver(db=db).prediction(stored).key == "taxon:18976"


def test_identity_changes_invalidate_predictions_but_not_text_embeddings():
    first = SpeciesLabels(["Parrot"], {"Parrot": RED})
    second = SpeciesLabels(["Parrot"], {"Parrot": BROWED})
    assert canonicalize_labels(first) == canonicalize_labels(second)
    assert compute_full_fingerprint(first) != compute_full_fingerprint(second)
    assert _ordered_labels_identity(first) != _ordered_labels_identity(second)
    assert compute_full_fingerprint(SpeciesLabels(["Parrot"])) == compute_full_fingerprint(["Parrot"])


def test_edited_prompt_does_not_reuse_stale_identity(tmp_path, monkeypatch):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    path = save_labels("Birds", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": RED}))
    with open(path, "w") as f:
        f.write("Other parrot\n")
    assert read_label_file(path).identities == {}


def test_conflicting_label_sources_are_split_by_scientific_name(tmp_path, monkeypatch, db):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    a = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": RED}))
    b = save_labels("B", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": BROWED}))
    labels = load_merged_labels([{"labels_file": a}, {"labels_file": b}])
    assert labels == ["Parrot (Amazona rhodocorytha)", "Parrot (Amazona viridigenalis)"]
    assert labels.identities["Parrot (Amazona viridigenalis)"]["taxon_id"] == 18976
    assert labels.disambiguated == labels
    assert labels.dropped_ambiguous == []
    # Each prompt reads back as the taxon it names, not as a bare common name.
    resolver = SpeciesResolver(db=db)
    assert resolver.display(labels[0]).key == "taxon:18997"
    assert resolver.display(labels[1]).key == "taxon:18976"


def test_case_only_collision_between_taxa_keeps_both_species(tmp_path, monkeypatch):
    """`Chia` and `chia` are different Salvia species in one iNat region."""
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot", "parrot"], {"Parrot": RED, "parrot": BROWED},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    # Each taxon keeps the spelling its own source used.
    assert labels == ["Parrot (Amazona viridigenalis)", "parrot (Amazona rhodocorytha)"]


def test_fetched_shared_common_name_is_qualified_at_download(tmp_path, monkeypatch):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    payload = {"total_results": 2, "results": [
        {"taxon": {"id": source["taxon_id"], "name": source["scientific_name"],
                   "preferred_common_name": "Parrot", "rank": "species"}}
        for source in (RED, BROWED)
    ]}
    with patch("labels.urllib.request.urlopen") as request:
        request.return_value.__enter__.return_value.read.return_value = json.dumps(payload).encode()
        fetched = fetch_species_list(14, ["birds"])
    assert sorted(fetched) == ["Parrot (Amazona rhodocorytha)", "Parrot (Amazona viridigenalis)"]
    assert len(fetched.disambiguated) == 2
    path = save_labels("California birds", 14, "California", ["birds"], fetched)
    reloaded = load_merged_labels([{"labels_file": path}])
    assert sorted(reloaded) == sorted(fetched)
    assert reloaded.identities["Parrot (Amazona viridigenalis)"]["taxon_id"] == 18976
    Classifier.__new__(Classifier)  # constructing for real needs model files


def test_qualified_and_bare_prompts_for_sibling_taxa_do_not_reintroduce_ambiguity(
    tmp_path, monkeypatch,
):
    """One list already split; another still names one of the pair bare.

    Grouping on the unqualified name is what keeps the bare prompt from
    surviving the taxon dedupe and answering for both species again."""
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    split = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot (Amazona viridigenalis)", "Parrot (Amazona rhodocorytha)"],
        {"Parrot (Amazona viridigenalis)": RED,
         "Parrot (Amazona rhodocorytha)": BROWED},
    ))
    bare = save_labels("B", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": RED}))
    for order in ([split, bare], [bare, split]):
        labels = load_merged_labels([{"labels_file": p} for p in order])
        assert labels == [
            "Parrot (Amazona rhodocorytha)", "Parrot (Amazona viridigenalis)",
        ], order
        assert labels.identities["Parrot (Amazona viridigenalis)"]["taxon_id"] == 18976


def test_already_split_list_reloads_to_the_same_prompts(tmp_path, monkeypatch):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot (Amazona viridigenalis)", "Parrot (Amazona rhodocorytha)"],
        {"Parrot (Amazona viridigenalis)": RED,
         "Parrot (Amazona rhodocorytha)": BROWED},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    assert labels == ["Parrot (Amazona rhodocorytha)", "Parrot (Amazona viridigenalis)"]
    assert labels.identities["Parrot (Amazona rhodocorytha)"]["taxon_id"] == 18997


def test_prompt_that_is_its_own_binomial_is_not_double_qualified(tmp_path, monkeypatch):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Amazona viridigenalis", "amazona viridigenalis"],
        {"Amazona viridigenalis": RED,
         "amazona viridigenalis": {**BROWED, "common_name": ""}},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    assert labels == ["Amazona viridigenalis", "amazona viridigenalis (Amazona rhodocorytha)"]


def test_two_taxon_ids_sharing_a_binomial_keep_separate_prompts(tmp_path, monkeypatch, db):
    """Qualifying by scientific name alone would produce one string for
    both, silently costing a class; the taxon form keeps them apart."""
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    twin = {**RED, "taxon_id": 99999}
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot", "parrot"], {"Parrot": RED, "parrot": twin},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    assert labels == ["Parrot (taxon 18976)", "parrot (taxon 99999)"]
    assert labels.identities["Parrot (taxon 18976)"]["taxon_id"] == 18976
    assert labels.identities["parrot (taxon 99999)"]["taxon_id"] == 99999
    # The suffix is a form review already reads back as explicit evidence.
    assert SpeciesResolver(db=db).display(labels[0]).key == "taxon:18976"


def test_generated_prompt_cannot_take_a_name_another_taxon_already_uses(
    tmp_path, monkeypatch,
):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    # Two taxa called "Parrot" qualify to "Parrot (Amazona viridigenalis)",
    # which a third source already uses verbatim for a different species.
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot", "parrot", "Parrot (Amazona viridigenalis)"],
        {"Parrot": RED, "parrot": BROWED,
         "Parrot (Amazona viridigenalis)": LILAC},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    assert sorted(labels) == [
        "Parrot (Amazona viridigenalis) (taxon 18993)",
        "Parrot (taxon 18976)",
        "parrot (Amazona rhodocorytha)",
    ]
    taxa = {e["taxon_id"] for e in labels.identities.values()}
    assert taxa == {18976, 18993, 18997}, "no class may be lost to a name clash"


def test_a_saved_taxon_qualified_prompt_regroups_with_a_bare_one(tmp_path, monkeypatch):
    """The (taxon N) fallback is as persistable as the binomial one, so a
    later merge has to see through it too."""
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    twin = {**RED, "taxon_id": 99999}
    split = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot (taxon 18976)", "parrot (taxon 99999)"],
        {"Parrot (taxon 18976)": RED, "parrot (taxon 99999)": twin},
    ))
    bare = save_labels("B", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": RED}))
    for order in ([split, bare], [bare, split]):
        labels = load_merged_labels([{"labels_file": p} for p in order])
        assert labels == ["Parrot (taxon 18976)", "parrot (taxon 99999)"], order
        assert "Parrot" not in labels, "the bare prompt would answer for both"


def test_a_generated_fallback_never_overwrites_another_taxon(tmp_path, monkeypatch):
    """Second-order clash: the taxon-qualified fallback for one species is
    already some third species' literal prompt."""
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    twin = {**RED, "taxon_id": 99999}
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot", "parrot", "Parrot (taxon 18976)"],
        {"Parrot": RED, "parrot": twin, "Parrot (taxon 18976)": LILAC},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    # The prompt names 18976, so 18976 keeps it; the third species cannot
    # answer to a string that reads as someone else and is reported dropped.
    assert labels.identities["Parrot (taxon 18976)"]["taxon_id"] == 18976
    assert labels.dropped_ambiguous == ["Parrot (taxon 18976)"]
    assert len({keyword_match_key(n) for n in labels}) == len(labels)
    assert LILAC["taxon_id"] not in {
        e.get("taxon_id") for e in labels.identities.values()
    }


def test_irrecoverably_ambiguous_label_is_dropped_and_named(tmp_path, monkeypatch):
    """A list written before the rewrite kept no scientific names to split by."""
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Honey Mushroom", "Lilac-crowned Parrot"],
        {"Honey Mushroom": {"ambiguous": True}, "Lilac-crowned Parrot": LILAC},
    ))
    labels = load_merged_labels([{"labels_file": path}])
    assert labels == ["Lilac-crowned Parrot"]
    assert labels.dropped_ambiguous == ["Honey Mushroom"]
    assert not [e for e in labels.identities.values() if e.get("ambiguous")]


def test_legacy_text_spelling_fold_is_unchanged(tmp_path):
    """No identities, no rewrite: cached runs keyed on this text stay valid."""
    path = tmp_path / "hand-authored.txt"
    path.write_text("Say's Phoebe\nSay's phoebe\nBosc's Fringe-toed lizard\n")
    labels = load_merged_labels([{"labels_file": str(path)}])
    assert labels == ["Bosc's Fringe-toed lizard", "Say's Phoebe"]
    assert labels.identities == {}
    assert labels.dropped_ambiguous == []


def test_report_paths_load_the_list_the_classify_job_will_use(tmp_path, monkeypatch):
    from labels import load_label_set

    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    path = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot", "parrot"], {"Parrot": RED, "parrot": BROWED},
    ))
    # The raw file still holds the pre-merge prompts; every caller that only
    # reports on a set (embedding matrix, precompute, readiness) must not.
    assert read_label_file(path) == ["Parrot", "parrot"]
    assert load_label_set(path) == load_merged_labels([{"labels_file": path}])

    # Identity-free files too: every run the UI starts sends labels_files,
    # which folds "Robin"/"robin" into one class, so reporting the raw pair
    # would name a count and warm an identity the run never uses.
    legacy = tmp_path / "hand-authored.txt"
    legacy.write_text("Robin\nrobin\n")
    assert read_label_file(str(legacy)) == ["Robin", "robin"]
    assert load_label_set(str(legacy)) == ["Robin"]


def test_a_file_that_backs_no_class_is_not_named_as_a_label_source(
    tmp_path, monkeypatch,
):
    """Its prompts were all dropped, so it must not enter the fingerprint's
    source list — deleting it later would otherwise make an unchanged merged
    run look stale."""
    from labels import load_merged_labels_with_metas

    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    usable = save_labels("A", 14, "CA", ["birds"],
                         SpeciesLabels(["Lilac-crowned Parrot"], {"Lilac-crowned Parrot": LILAC}))
    useless = save_labels("B", 14, "CA", ["birds"], SpeciesLabels(
        ["Honey Mushroom"], {"Honey Mushroom": {"ambiguous": True}},
    ))
    labels, metas = load_merged_labels_with_metas(
        [{"labels_file": usable}, {"labels_file": useless}]
    )
    assert labels == ["Lilac-crowned Parrot"]
    assert [m["labels_file"] for m in metas] == [usable]

    # Same for a hand-authored bare name dropped because two source-backed
    # files contested it: the qualified prompts are not its doing.
    legacy = tmp_path / "hand-authored.txt"
    legacy.write_text("Parrot\n")
    split_a = save_labels("D", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": RED}))
    split_b = save_labels("E", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": BROWED}))
    labels, metas = load_merged_labels_with_metas([
        {"labels_file": split_a}, {"labels_file": split_b},
        {"labels_file": str(legacy)},
    ])
    assert labels == ["Parrot (Amazona rhodocorytha)", "Parrot (Amazona viridigenalis)"]
    assert [m["labels_file"] for m in metas] == [split_a, split_b]

    # A source-backed file whose prompt loses a name clash outright is not
    # credited either: the winning class is another taxon's.
    twin = {**RED, "taxon_id": 99999}
    clash_a = save_labels("F", 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": RED}))
    clash_b = save_labels("G", 14, "CA", ["birds"], SpeciesLabels(["parrot"], {"parrot": twin}))
    loser = save_labels("H", 14, "CA", ["birds"], SpeciesLabels(
        ["Parrot (taxon 18976)"], {"Parrot (taxon 18976)": LILAC},
    ))
    labels, metas = load_merged_labels_with_metas([
        {"labels_file": clash_a}, {"labels_file": clash_b}, {"labels_file": loser},
    ])
    assert LILAC["taxon_id"] not in {e.get("taxon_id") for e in labels.identities.values()}
    assert [m["labels_file"] for m in metas] == [clash_a, clash_b]

    # ...and not when the same taxon survives through a different file:
    # kept identities are merge-wide and say nothing about who produced them.
    elsewhere = save_labels("I", 14, "CA", ["birds"], SpeciesLabels(
        ["Lilac-crowned Parrot"], {"Lilac-crowned Parrot": LILAC},
    ))
    labels, metas = load_merged_labels_with_metas([
        {"labels_file": clash_a}, {"labels_file": clash_b},
        {"labels_file": loser}, {"labels_file": elsewhere},
    ])
    assert "Lilac-crowned Parrot" in labels
    assert [m["labels_file"] for m in metas] == [clash_a, clash_b, elsewhere]

    # A file whose only spelling loses a collision still backs the class.
    variant = save_labels("C", 14, "CA", ["birds"],
                          SpeciesLabels(["lilac-crowned parrot"], {"lilac-crowned parrot": LILAC}))
    _labels, metas = load_merged_labels_with_metas(
        [{"labels_file": usable}, {"labels_file": variant}]
    )
    assert [m["labels_file"] for m in metas] == [usable, variant]


def test_classifier_still_refuses_an_ambiguous_label_set():
    with pytest.raises(ValueError, match="multiple taxa"):
        Classifier(SpeciesLabels(["Parrot"], {"Parrot": {"ambiguous": True}}))


def test_merged_source_synonyms_do_not_split_softmax_probability(tmp_path, monkeypatch):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    a = save_labels("A", 14, "CA", ["birds"], SpeciesLabels(["Red-crowned Amazon"], {"Red-crowned Amazon": RED}))
    b = save_labels("B", 14, "CA", ["birds"], SpeciesLabels(["Red-crowned Parrot"], {"Red-crowned Parrot": RED}))
    first = load_merged_labels([{"labels_file": a}, {"labels_file": b}])
    second = load_merged_labels([{"labels_file": b}, {"labels_file": a}])
    assert first == second == ["Red-crowned Amazon"]
    assert compute_full_fingerprint(first) == compute_full_fingerprint(second)


def test_source_taxon_id_survives_name_changes(taxonomy):
    identity = SpeciesResolver(taxonomy=taxonomy).resolve(
        "Old name", source={"taxon_id": 18976, "scientific_name": "Oldgenus viridigenalis"},
    )
    assert identity.scientific_name == RED["scientific_name"]
    assert identity.display_name == "Red-crowned Parrot"


def _photo(db, tmp_path, name="photo.jpg"):
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Photos")
    pid = photo_ingest.add_photo(db, folder, name, ".jpg", 1000, 1.0, timestamp="2026-09-01T10:00:00")
    det = db.detections.save(pid, [{"box": {"x": .1, "y": .1, "w": .5, "h": .5},
                                    "confidence": .99}], detector_model="megadetector-v6")[0]
    db.commit()
    return pid, det


def test_repair_preserves_review_state_and_is_idempotent(db, tmp_path):
    pid, det = _photo(db, tmp_path)
    db.predictions.add(det, "Red-crowned Amazon", .91, "BioCLIP-2.5", status="accepted",
                      labels_fingerprint="abcdef123456", taxonomy={"scientific_name": BROWED["scientific_name"]})
    db.predictions.add(det, "Red-browed Parrot", .8, "iNat21", labels_fingerprint="tol",
                      taxonomy={"scientific_name": BROWED["scientific_name"]})
    db.commit()
    before = [tuple(r) for r in db.conn.execute("SELECT * FROM prediction_review")]
    plan = plan_repairs(db)
    assert len(plan) == 1
    with db.conn:
        assert apply_repairs(db, plan) == 1
    row = db.conn.execute("SELECT * FROM predictions WHERE id = ?", (plan[0]["id"],)).fetchone()
    assert row["species"] == "Red-crowned Amazon"
    assert row["confidence"] == .91
    assert row["scientific_name"] == RED["scientific_name"]
    assert row["source_taxon_id"] == 18976
    assert [tuple(r) for r in db.conn.execute("SELECT * FROM prediction_review")] == before
    assert plan_repairs(db) == []
    audit = db.conn.execute("SELECT * FROM species_identity_repairs").fetchone()
    assert json.loads(audit["before_json"])["scientific_name"] == BROWED["scientific_name"]


def test_stale_repair_plan_rolls_back(db, tmp_path):
    _, det = _photo(db, tmp_path)
    db.predictions.add(det, "Red-crowned Amazon", .9, "BioCLIP-2.5", labels_fingerprint="custom",
                      taxonomy={"scientific_name": BROWED["scientific_name"]})
    db.commit()
    plan = plan_repairs(db)
    db.conn.execute("UPDATE predictions SET scientific_name = 'changed'")
    db.conn.commit()
    with pytest.raises(ValueError, match="changed after"), db.conn:
        apply_repairs(db, plan)
    assert db.conn.execute("SELECT scientific_name FROM predictions").fetchone()[0] == "changed"


def test_upgrade_repairs_existing_database_once(db, tmp_path):
    _, det = _photo(db, tmp_path)
    db.predictions.add(det, "Red-crowned Amazon", .9, "BioCLIP-2.5", status="rejected",
                      labels_fingerprint="custom", taxonomy={"scientific_name": BROWED["scientific_name"]})
    db.commit()
    from species_identity import resolution_identity
    db.meta.set("species_identity_repair:" + resolution_identity(), "0")
    db.commit()
    path = db._db_path
    db.close()
    for _ in range(2):
        upgraded = Database(path)
        try:
            assert upgraded.conn.execute("SELECT scientific_name FROM predictions").fetchone()[0] == RED["scientific_name"]
            assert upgraded.conn.execute("SELECT status FROM prediction_review").fetchone()[0] == "rejected"
            assert upgraded.conn.execute("SELECT count(*) FROM species_identity_repairs").fetchone()[0] == 1
        finally:
            upgraded.close()


def _parrot_keywords(db):
    db.conn.execute("DELETE FROM taxa")
    db.conn.executemany(
        "INSERT INTO taxa (id, inat_id, name, common_name, rank) VALUES (?, ?, ?, ?, 'species')",
        [(71, RED["taxon_id"], RED["scientific_name"], "Red-crowned Parrot"),
         (72, BROWED["taxon_id"], BROWED["scientific_name"], "Red-browed Parrot")],
    )
    db.conn.executemany(
        "INSERT INTO keywords (id, name, type, is_species, taxon_id, source_taxon_id, parent_id) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(901, "Red-crowned amazon", "taxonomy", 1, 72, None, None),
         (902, "Red-browed Parrot", "taxonomy", 1, 72, None, None),
         (903, "Red-crowned Amazon", "taxonomy", 1, 72, BROWED["taxon_id"], 902),
         (904, "Red-crowned Parrot", "individual", 0, None, None, None)],
    )
    db.commit()


def _keyword_taxa(db):
    return dict(db.conn.execute("SELECT id, taxon_id FROM keywords WHERE id > 900").fetchall())


def test_upgrade_links_a_corrected_name_to_its_own_species_once(db):
    from species_identity import resolution_identity

    _parrot_keywords(db)
    db.meta.set("species_keyword_repair:" + resolution_identity(), "0")
    db.commit()
    path = db._db_path
    db.close()

    db = Database(path)
    # The tag moves; other species, sourced links and people named alike do not.
    assert _keyword_taxa(db) == {901: 71, 902: 72, 903: 72, 904: None}
    assert db.conn.execute("SELECT name FROM keywords WHERE id = 901").fetchone()[0] == "Red-crowned amazon"
    db.conn.execute("UPDATE keywords SET taxon_id = 72 WHERE id = 901")
    db.conn.commit()
    db.close()

    db = Database(path)
    assert _keyword_taxa(db)[901] == 72
    db.close()


def test_keyword_relink_waits_until_the_catalog_has_the_species(db):
    from species_identity_repair import relink_keywords_on_upgrade

    db.conn.execute("DELETE FROM taxa")
    db.commit()
    assert relink_keywords_on_upgrade(db) == 0
    _parrot_keywords(db)
    assert relink_keywords_on_upgrade(db) == 1
    assert _keyword_taxa(db)[901] == 71
    assert relink_keywords_on_upgrade(db) == 0


@pytest.mark.parametrize("same_species", [True, False])
def test_burst_grouping_uses_identity_and_keeps_raw_labels(db, tmp_path, taxonomy, same_species):
    from datetime import datetime

    from classify_job import _store_grouped_predictions
    raw = []
    for i, source in enumerate([RED, RED if same_species else BROWED]):
        pid, det = _photo(db, tmp_path, f"photo-{i}.jpg")
        name = ["Red-crowned Amazon", "Red-crowned Parrot"][i] if same_species else "Parrot"
        raw.append({"photo": {"id": pid, "filename": f"photo-{i}.jpg"},
                    "folder_path": str(tmp_path), "detection_id": det,
                    "prediction": name, "confidence": .9, "alternatives": [],
                    "taxonomy": {"taxon_id": source["taxon_id"], "scientific_name": source["scientific_name"]},
                    "timestamp": datetime(2026, 9, 1, 10, 0, i)})
    _store_grouped_predictions(raw, "test-job", "BioCLIP-2.5", 10, .99, taxonomy, db, "custom")
    rows = db.predictions.get_rows()
    assert len(rows) == 2
    assert {r["species"] for r in rows} == {r["prediction"] for r in raw}
    if same_species:
        assert rows[0]["group_id"] and rows[0]["group_id"] == rows[1]["group_id"]
        assert all(r["vote_count"] == 2 for r in rows)
    else:
        assert all(r["group_id"] is None for r in rows)


def test_pipeline_agrees_across_models_and_preserves_native_identity(db, tmp_path):
    _, det = _photo(db, tmp_path)
    db.predictions.add(det, "Red-crowned Amazon", .92, "BioCLIP-2.5", labels_fingerprint="custom",
                      taxonomy={"scientific_name": RED["scientific_name"], "taxon_id": 18976})
    db.predictions.add(det, "Red-crowned Parrot", .9, "iNat21", labels_fingerprint="tol",
                      taxonomy={"scientific_name": RED["scientific_name"]})
    db.commit()
    photos = load_photo_features(db)
    assert len(photos) == 1
    assert {p[0] for p in photos[0]["species_top5"]} == {"Red-crowned Parrot"}
    assert db.keyword_taxa.lookup_taxon_id("Red-crowned Amazon", species_only=True) is not None


def test_cached_names_refresh_without_rewriting_confirmations(taxonomy):
    data = {"photos": [{"id": 1, "species_top5": [["Red-crowned Amazon", .9, "BioCLIP"]],
                        "confirmed_species": "My chosen keyword"}],
            "encounters": [{"photo_ids": [1], "species": ["Red-crowned Amazon", .9],
                            "confirmed_species": "My chosen keyword", "bursts": []}]}
    normalize_cached_species(data, SpeciesResolver(taxonomy=taxonomy))
    assert data["encounters"][0]["species"][0] == "Red-crowned Parrot"
    assert data["photos"][0]["confirmed_species"] == "My chosen keyword"
    assert data["encounters"][0]["confirmed_species"] == "My chosen keyword"


def test_process_review_does_not_flag_confirmed_synonym_as_conflict(taxonomy):
    from pipeline import attach_species_identities

    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required to execute the review comparison")
    data = {"photos": [{"id": 1, "confirmed_species": "Red-crowned Amazon",
                        "species_top5": [["Red-crowned Parrot", .99, "BioCLIP"]]}]}
    attach_species_identities(data, SpeciesResolver(taxonomy=taxonomy))
    html = _review_module("species-conflicts.js")
    start = html.index("var SPECIES_CONFLICT_THRESHOLDS")
    end = html.index("function buildSpeciesConflictEvidence", start)
    source = ("var pipelineResults = " + json.dumps(data) + ";\n"
              + _SPECIES_CONFLICT_SHIM + html[start:end]
              + "\nprocess.stdout.write(JSON.stringify(analyzePhotoSpeciesConflict("
                "pipelineResults.photos[0], 'Red-crowned Amazon')));")
    result = subprocess.run([node, "-e", source], capture_output=True, text=True, check=True, timeout=15)
    evidence = json.loads(result.stdout)
    assert evidence["severity"] is None
    assert evidence["expectedSupport"] == .99


def test_resolution_policy_is_part_of_portable_runtime(monkeypatch):
    args = ({"model": "test"}, "a" * 64, "b" * 64)
    before = classifier_runtime_fingerprint(*args)
    monkeypatch.setattr("species_identity.RESOLUTION_VERSION", "next-policy")
    assert classifier_runtime_fingerprint(*args) != before


@pytest.mark.parametrize("value", [True, -1, "18976", [], {}, 1 << 63])
def test_portable_source_id_validation(value):
    with pytest.raises(CacheFormatError):
        _validate_candidate_taxonomy({"taxon_id": value})


def test_taxonomy_ambiguous_common_name_stays_unresolved(tmp_path):
    path = tmp_path / "taxonomy.json"
    path.write_text(json.dumps({"taxa_by_common": {"parrot": RED},
                                "taxa_by_scientific": {RED["scientific_name"].lower(): RED},
                                "ambiguous_common_names": ["parrot"]}))
    tax = Taxonomy(path)
    assert tax.lookup("Parrot") is None
    assert tax.lookup(RED["scientific_name"])["taxon_id"] == 18976


def test_legacy_dwca_requires_refresh_before_common_name_inference(tmp_path):
    path = tmp_path / "taxonomy.json"
    payload = {"source": "iNaturalist DWCA", "taxa_by_common": {"parrot": LILAC},
               "taxa_by_scientific": {LILAC["scientific_name"].lower(): LILAC}}
    path.write_text(json.dumps(payload))
    legacy = Taxonomy(path)
    assert legacy.lookup("parrot") is None
    assert legacy.lookup(LILAC["scientific_name"])["taxon_id"] == LILAC["taxon_id"]
    assert legacy.lookup_id(LILAC["taxon_id"])["scientific_name"] == LILAC["scientific_name"]
    # Saving an API miss must not make an old index look verified.
    legacy._dirty = True
    legacy.save()
    assert Taxonomy(path).lookup("parrot") is None
    assert "parrot" in json.loads(path.read_text())["ambiguous_common_names"]
    payload.update(common_name_identity_version=1, ambiguous_common_names=[])
    path.write_text(json.dumps(payload))
    assert Taxonomy(path).lookup("parrot")["taxon_id"] == LILAC["taxon_id"]


def test_unversioned_database_does_not_trust_discarded_alias_collisions(db):
    db.conn.execute("INSERT INTO taxa_common_names (taxon_id, name, locale) "
                    "SELECT id, 'Parrot', 'en' FROM taxa WHERE inat_id = ?", (LILAC["taxon_id"],))
    db.meta.set("common_name_identity_version", "")
    db.commit()
    resolver = SpeciesResolver(db=db)
    assert resolver.resolve("Parrot").key == "name:parrot"
    assert resolver.resolve(LILAC["scientific_name"]).taxon_id == LILAC["taxon_id"]
    assert resolver.resolve("Red-crowned Amazon").taxon_id == 18976


def test_unversioned_database_identifies_a_preferred_name_only_one_taxon_carries(db):
    """A bare model label and a native scientific one are the same review row.

    The catalog cannot certify *alternate* names until it is re-downloaded,
    but a preferred name it holds exactly once is not an index entry that a
    lossy import could have collapsed. Refusing it used to split one species
    into two Accept buttons: the bare label under ``name:`` and the native
    prediction under ``taxon:``, the second one wearing a "(Amazona finschi)"
    suffix because its own common name no longer resolved back to it.
    """
    db.meta.set("common_name_identity_version", "")
    db.commit()
    resolver = SpeciesResolver(db=db)
    bare = resolver.prediction({
        "species": LILAC["common_name"], "classifier_model": "BioCLIP-2.5",
        "labels_fingerprint": "custom",
    })
    native = resolver.prediction({
        "species": LILAC["common_name"], "scientific_name": LILAC["scientific_name"],
        "classifier_model": "iNat21 (EVA-02 Large)", "labels_fingerprint": "tol",
    })
    assert bare.key == native.key == f"taxon:{LILAC['taxon_id']}"
    assert bare.display_name == native.display_name == LILAC["common_name"]
    # Keyword rows are spelled however the catalog stored them.
    assert resolver.resolve(LILAC["common_name"].lower()).key == bare.key


def test_unversioned_database_refuses_a_preferred_name_two_taxa_share(db):
    db.conn.execute("UPDATE taxa SET common_name = ? WHERE inat_id = ?",
                    (LILAC["common_name"], RED["taxon_id"]))
    db.meta.set("common_name_identity_version", "")
    db.commit()
    resolver = SpeciesResolver(db=db)
    assert resolver.resolve(LILAC["common_name"]).key == "name:" + keyword_match_key(LILAC["common_name"])
    assert resolver.resolve(LILAC["scientific_name"]).taxon_id == LILAC["taxon_id"]


def test_verified_database_still_refuses_a_name_the_index_called_ambiguous(db):
    db.meta.set("ambiguous_common_names", json.dumps([LILAC["common_name"].lower()]))
    db.commit()
    resolver = SpeciesResolver(db=db)
    assert resolver.resolve(LILAC["common_name"]).taxon_id is None


def test_import_preserves_ambiguity_even_when_only_one_preferred_name_matches(db, tmp_path):
    from taxonomy import populate_taxa_db_from_json

    path = tmp_path / "taxonomy.json"
    path.write_text(json.dumps({"common_name_identity_version": 1, "ambiguous_common_names": ["lilac-crowned parrot"],
                                "taxa_by_common": {}, "taxa_by_scientific": {LILAC["scientific_name"].lower(): LILAC}}))
    populate_taxa_db_from_json(db, path)
    assert SpeciesResolver(db=db).resolve("Lilac-crowned Parrot").taxon_id is None
    assert SpeciesResolver(db=db).resolve(LILAC["scientific_name"]).taxon_id == LILAC["taxon_id"]


@pytest.mark.parametrize("species_list", [["Red-crowned Amazon"], []])
def test_cached_refresh_preserves_authoritative_unconfirmed_override(taxonomy, species_list):
    override = {"species": "Red-crowned Amazon", "species_list": species_list, "confirmed": False}
    data = {"photos": [{"id": 1, "species_top5": [["Red-crowned Amazon", .9, "BioCLIP"]]}],
            "encounters": [{"photo_ids": [1], "bursts": [{"photo_ids": [1], "species_override": override}]}]}
    before = dict(override)
    normalize_cached_species(data, SpeciesResolver(taxonomy=taxonomy))
    assert override == before
    assert data["photos"][0]["species_top5"][0][0] == "Red-crowned Parrot"


@pytest.mark.parametrize("field", ["species", "classifier_model", "labels_fingerprint", "detection_id"])
def test_repair_rejects_changed_eligibility_and_run_key(db, tmp_path, field):
    _, det = _photo(db, tmp_path)
    _, other_det = _photo(db, tmp_path, "other.jpg")
    db.predictions.add(det, "Red-crowned Amazon", .9, "BioCLIP-2.5", labels_fingerprint="custom",
                      taxonomy={"scientific_name": BROWED["scientific_name"]})
    db.commit()
    plan = plan_repairs(db)
    value = other_det if field == "detection_id" else "changed"
    db.conn.execute(f"UPDATE predictions SET {field} = ?", (value,))
    db.conn.commit()
    with pytest.raises(ValueError, match="changed after"), db.conn:
        apply_repairs(db, plan)
    assert db.conn.execute("SELECT scientific_name FROM predictions").fetchone()[0] == BROWED["scientific_name"]
    assert db.conn.execute("SELECT count(*) FROM species_identity_repairs").fetchone()[0] == 0


def test_id_only_taxonomy_controls_matching_and_enrichment(db, tmp_path, taxonomy):
    from classify_job import _store_grouped_predictions

    pid, det = _photo(db, tmp_path)
    raw = [{"photo": {"id": pid, "filename": "photo.jpg"}, "folder_path": str(tmp_path),
            "detection_id": det, "prediction": "Red-crowned Amazon", "confidence": .9,
            "alternatives": [], "taxonomy": {"taxon_id": 18997}, "timestamp": None}]
    with patch("classify_job.store_predictions._categorize_detection_prediction", return_value="new") as category, \
         patch("classify_job.store_predictions._can_auto_accept_detection_prediction", return_value=False) as accept:
        _store_grouped_predictions(raw, "test-job", "BioCLIP", 10, .99, taxonomy, db, "custom")
    assert category.call_args.args[0] == BROWED["scientific_name"]
    assert accept.call_args.args[0] == BROWED["scientific_name"]
    stored = db.conn.execute("SELECT scientific_name, source_taxon_id FROM predictions").fetchone()
    assert tuple(stored) == (BROWED["scientific_name"], 18997)


@pytest.mark.parametrize("complete", [True, False])
def test_api_common_names_verify_only_complete_refresh(db, complete):
    from taxonomy import fetch_common_names

    db.meta.set("common_name_identity_version", "")
    db.commit()
    db.conn.execute("INSERT INTO taxa_common_names (taxon_id, name, locale) "
                    "SELECT id, 'Stale alias', 'en' FROM taxa WHERE inat_id = ?", (RED["taxon_id"],))
    entries = [RED, BROWED, LILAC] if complete else [RED]
    results = [{"id": e["taxon_id"], "preferred_common_name": e["common_name"],
                "names": [{"name": "Shared alias", "locale": "en"}]} for e in entries]
    with patch("taxonomy.requests.get") as request:
        request.return_value.status_code = 200
        request.return_value.json.return_value = {"results": results}
        fetch_common_names(db)
    assert db.meta.get("common_name_identity_version") == ("1" if complete else "")
    assert SpeciesResolver(db=db).resolve("Shared alias").taxon_id is None
    assert not db.conn.execute("SELECT 1 FROM taxa_common_names WHERE name = 'Stale alias'").fetchone()
    if complete:
        assert SpeciesResolver(db=db).resolve("Lilac-crowned Parrot").taxon_id == LILAC["taxon_id"]


def test_api_lookup_cannot_reintroduce_ambiguous_names(tmp_path):
    path = tmp_path / "taxonomy.json"
    path.write_text(json.dumps({"taxa_by_common": {}, "ambiguous_common_names": ["parrot"],
                                "taxa_by_scientific": {RED["scientific_name"].lower(): RED}}))
    tax = Taxonomy(path)
    with patch("urllib.request.urlopen") as request:
        assert tax.api_lookup("Parrot") is None
    request.assert_not_called()
    assert tax.lookup("Parrot") is None


def test_stored_id_only_prediction_retains_source_identity(db, tmp_path, taxonomy):
    _, det = _photo(db, tmp_path)
    db.predictions.add(det, "Red-crowned Amazon", .9, "BioCLIP", labels_fingerprint="custom",
                      taxonomy={"taxon_id": BROWED["taxon_id"]})
    db.commit()
    row = db.conn.execute("SELECT * FROM predictions").fetchone()
    for resolver in (SpeciesResolver(db=db), SpeciesResolver(taxonomy=taxonomy), SpeciesResolver()):
        assert resolver.prediction(row).key == "taxon:18997"
    assert load_photo_features(db)[0]["species_top5"][0][0] == BROWED["common_name"]


@pytest.mark.parametrize("same_taxon", [False, True])
def test_pipeline_serialization_keeps_unresolved_source_keys(db, tmp_path, same_taxon):
    from encounters import _confident_species_disagreement, encounter_species_label, sim_species
    from pipeline import _build_species_predictions, attach_species_identities, serialize_results

    for i, tid in enumerate([900001, 900001 if same_taxon else 900002]):
        _, det = _photo(db, tmp_path, f"unknown-{i}.jpg")
        db.predictions.add(det, "Unknown parrot", .99, "BioCLIP", labels_fingerprint="custom",
                          taxonomy={"taxon_id": tid})
        db.commit()
    photos = load_photo_features(db)
    entries = [p["species_top5"][0] for p in photos]
    assert (entries[0][3] == entries[1][3]) == same_taxon
    assert (sim_species([entries[0]], [entries[1]]) > 0) == same_taxon
    assert (_confident_species_disagreement(*photos) is None) == same_taxon
    predictions = _build_species_predictions(photos)
    assert len(predictions) == (1 if same_taxon else 2)
    assert {p["species_key"] for p in predictions} == {e[3] for e in entries}
    data = serialize_results({"photos": photos, "summary": {}, "encounters": [
        {"photos": photos, "species": encounter_species_label(photos), "bursts": [photos]},
    ]})
    data = json.loads(json.dumps(data))
    resolver = SpeciesResolver(db=db)
    normalize_cached_species(data, resolver)
    attach_species_identities(data, resolver)
    normalize_cached_species(data, resolver)
    for photo, entry in zip(data["photos"], entries, strict=True):
        assert photo["species_top5"][0] == list(entry)
        assert data["species_identities"][entry[0]]["key"] == entry[3]
    assert len(data["encounters"][0]["species_predictions"]) == (1 if same_taxon else 2)
    node = shutil.which("node")
    if node:
        html = _review_module("species-conflicts.js")
        source = html[html.index("var SPECIES_CONFLICT_THRESHOLDS"):html.index("function buildSpeciesConflictEvidence")]
        script = ("var pipelineResults = " + json.dumps(data) + ";\n"
                  + _SPECIES_CONFLICT_SHIM + source
                  + "\nprocess.stdout.write(JSON.stringify(analyzePhotoSpeciesConflict("
                    "pipelineResults.photos[1], pipelineResults.photos[0].species_top5[0][0])));")
        result = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=15)
        assert json.loads(result.stdout)["severity"] == (None if same_taxon else "strong")


@pytest.mark.parametrize("same_taxon", [False, True])
def test_culling_groups_unresolved_taxa_by_id(db, tmp_path, same_taxon):
    from culling import analyze_for_culling

    for i, tid in enumerate([900001, 900001 if same_taxon else 900002]):
        pid, det = _photo(db, tmp_path, f"cull-{i}.jpg")
        db.predictions.add(det, "Unknown parrot", .99, "BioCLIP", labels_fingerprint="custom",
                          taxonomy={"taxon_id": tid})
        db.commit()
        db.conn.execute("UPDATE photos SET phash = '0000000000000000' WHERE id = ?", (pid,))
        detection_store.upsert_photo_embedding(db, pid, "BioCLIP", np.ones(4, dtype=np.float32).tobytes())
    db.conn.commit()
    result = analyze_for_culling(db)
    assert len(result["species_groups"]) == (1 if same_taxon else 2)
    assert len({g["species_key"] for g in result["species_groups"]}) == (1 if same_taxon else 2)
    if not same_taxon:
        assert result["suggested_rejects"] == 0


@pytest.mark.parametrize("key", ["scientific:unknownus species", "taxon:900001"])
def test_cache_refresh_keeps_original_scientific_spelling_without_local_taxon(db, key):
    entry = ["Unknownus species", .99, "BioCLIP", key]
    data = {"photos": [{"id": 1, "species_top5": [entry]}], "encounters": []}
    for _ in range(2):
        normalize_cached_species(data, SpeciesResolver(db=db))
        assert data["photos"][0]["species_top5"][0] == entry
    assert not data.get("species_names_refreshed")


def test_unknown_id_enrichment_does_not_borrow_common_name_taxonomy(db, tmp_path, taxonomy):
    from classify_job.store_predictions import _prediction_taxonomy

    evidence = _prediction_taxonomy(taxonomy, "Red-crowned Amazon", {"taxon_id": 900001})
    assert evidence == {"taxon_id": 900001}
    _, det = _photo(db, tmp_path)
    db.predictions.add(det, "Red-crowned Amazon", .9, "BioCLIP", labels_fingerprint="custom", taxonomy=evidence)
    db.commit()
    row = db.conn.execute("SELECT * FROM predictions").fetchone()
    assert row["source_taxon_id"] == 900001
    assert row["scientific_name"] is None
    assert row["taxonomy_genus"] is None
    assert SpeciesResolver(db=db).prediction(row).key == "taxon:900001"


def test_burst_votes_merge_different_labels_with_same_unknown_id(db, tmp_path):
    from datetime import datetime

    from classify_job import _store_grouped_predictions

    raw = []
    for i, name in enumerate(["Old parrot name", "New parrot name"]):
        pid, det = _photo(db, tmp_path, f"synonym-{i}.jpg")
        raw.append({"photo": {"id": pid, "filename": f"synonym-{i}.jpg"},
                    "folder_path": str(tmp_path), "detection_id": det,
                    "prediction": name, "confidence": .99, "alternatives": [],
                    "taxonomy": {"taxon_id": 900001}, "timestamp": datetime(2026, 9, 1, 10, 0, i)})
    _store_grouped_predictions(raw, "test-job", "BioCLIP", 10, .99, None, db, "custom")
    rows = db.predictions.get_rows()
    assert {r["species"] for r in rows} == {"Old parrot name", "New parrot name"}
    assert rows[0]["group_id"] == rows[1]["group_id"]
    for row in rows:
        assert row["vote_count"] == row["total_votes"] == 2
        assert json.loads(row["individual"]) == {"Old parrot name (taxon 900001)": 2}


def test_merged_metadata_updates_do_not_make_one_source_taxon_ambiguous(tmp_path, monkeypatch):
    monkeypatch.setattr("labels.LABELS_DIR", str(tmp_path))
    before = {"taxon_id": 900001, "scientific_name": "Oldgenus species", "rank": "species", "common_name": "Old name"}
    after = {"taxon_id": 900001, "scientific_name": "Newgenus species", "rank": "subspecies", "common_name": "New name"}
    paths = [save_labels(str(i), 14, "CA", ["birds"], SpeciesLabels(["Parrot"], {"Parrot": value}))
             for i, value in enumerate([before, after])]
    first = load_merged_labels([{"labels_file": p} for p in paths])
    second = load_merged_labels([{"labels_file": p} for p in reversed(paths)])
    assert first.identities["Parrot"]["taxon_id"] == 900001
    assert not first.identities["Parrot"].get("ambiguous")
    assert compute_full_fingerprint(first) == compute_full_fingerprint(second)


@pytest.mark.parametrize("source_backed", [True, False])
def test_acceptance_binds_source_ids_without_reassigning_same_name_keywords(db, tmp_path, source_backed):
    db.conn.execute("UPDATE taxa SET common_name = 'Shared parrot' WHERE inat_id IN (18976, 18997)")
    existing = db.keywords.add("Shared parrot", is_species=True)
    db.commit()
    original = dict(db.conn.execute("SELECT * FROM keywords WHERE id = ?", (existing,)).fetchone())
    accepted = []
    for i, tid in enumerate([18976, 18997]):
        pid, det = _photo(db, tmp_path, f"accept-{i}.jpg")
        evidence = {"scientific_name": RED["scientific_name"] if tid == 18976 else BROWED["scientific_name"]}
        if source_backed:
            evidence["taxon_id"] = tid
        db.predictions.add(det, "Shared parrot", .9, "BioCLIP", labels_fingerprint="custom" if source_backed else "tol", taxonomy=evidence)
        db.commit()
        prediction = detection_store.get_predictions_for_detection(db, det, min_classifier_conf=0)[0]
        result = review_decisions.accept_prediction(db, prediction["id"])
        row = db.conn.execute("SELECT k.*, t.inat_id FROM keywords k LEFT JOIN taxa t ON t.id = k.taxon_id WHERE k.id = ?",
                              (result["keyword_id"],)).fetchone()
        assert row["inat_id"] == row["source_taxon_id"] == tid
        assert result["species"] == row["name"]
        accepted.append(result["keyword_id"])
    assert len(set(accepted)) == 2
    assert db.conn.execute("SELECT taxon_id FROM keywords WHERE id = ?", (existing,)).fetchone()[0] == original["taxon_id"]


def test_unknown_accepted_source_id_survives_name_changes_and_taxonomy_import(db, tmp_path):
    from taxonomy import populate_taxa_db_from_json

    accepted = []
    for i, name in enumerate(["First name", "Later name"]):
        _, det = _photo(db, tmp_path, f"unknown-accept-{i}.jpg")
        db.predictions.add(det, name, .9, "BioCLIP", labels_fingerprint="custom", taxonomy={"taxon_id": 900001})
        db.commit()
        prediction = detection_store.get_predictions_for_detection(db, det, min_classifier_conf=0)[0]
        accepted.append(review_decisions.accept_prediction(db, prediction["id"])["keyword_id"])
    assert accepted[0] == accepted[1]
    keyword = db.conn.execute("SELECT * FROM keywords WHERE id = ?", (accepted[0],)).fetchone()
    assert keyword["source_taxon_id"] == 900001 and keyword["taxon_id"] is None
    path = tmp_path / "fresh-taxonomy.json"
    entry = {"taxon_id": 900001, "scientific_name": "Newgenus species", "rank": "species"}
    path.write_text(json.dumps({"common_name_identity_version": 1,
                                "taxa_by_scientific": {"newgenus species": entry}, "taxa_by_common": {}}))
    populate_taxa_db_from_json(db, path)
    row = db.conn.execute("SELECT t.inat_id, k.name FROM keywords k JOIN taxa t ON t.id = k.taxon_id WHERE k.id = ?",
                          (accepted[0],)).fetchone()
    assert row["inat_id"] == 900001
    assert row["name"] == keyword["name"]


@pytest.mark.parametrize("same_taxon", [False, True])
def test_review_keeps_homonymous_predictions_and_confirmed_tags_distinct(db, tmp_path, same_taxon):
    from encounters import encounter_species_label
    from pipeline import attach_species_identities, serialize_results

    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required to execute review comparisons")
    display = "Sharedus species"
    db.conn.execute("UPDATE taxa SET name = ?, common_name = NULL WHERE inat_id IN (18976, 18997)", (display,))
    tids = [18976, 18976 if same_taxon else 18997]
    pids = []
    for i, tid in enumerate(tids):
        pid, det = _photo(db, tmp_path, f"homonym-{i}.jpg")
        pids.append(pid)
        db.predictions.add(det, display, .99, "BioCLIP", labels_fingerprint="custom", taxonomy={"taxon_id": tid})
        db.commit()

    def payload():
        photos = load_photo_features(db)
        result = serialize_results({"photos": photos, "summary": {}, "encounters": [
            {"photos": photos, "species": encounter_species_label(photos), "bursts": [photos]},
        ]})
        attach_species_identities(result, SpeciesResolver(db=db))
        return result

    data = payload()
    assert all(p["species_top5"][0][0] == display for p in data["photos"])
    if not same_taxon:
        assert data["species_identities"][display]["key"] not in {"taxon:18976", "taxon:18997"}
    html = _review_module("species-conflicts.js")
    source = html[html.index("var SPECIES_CONFLICT_THRESHOLDS"):html.index("function formatSpeciesConfidence")]
    script = ("var pipelineResults = " + json.dumps(data) + ";\n"
              + _SPECIES_CONFLICT_SHIM + source
              + "\nvar photoMap = {}; pipelineResults.photos.forEach(function(p) { photoMap[p.id] = p; });"
                "process.stdout.write(JSON.stringify(buildSpeciesConflictEvidence(photoMap)));")
    result = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=15)
    evidence = json.loads(result.stdout)
    assert evidence[str(pids[1])]["severity"] == (None if same_taxon else "strong")
    # Legacy/manual same-name keywords can still refer to different taxa.
    for pid, tid in zip(pids, tids, strict=True):
        kid = db.conn.execute(
            "INSERT INTO keywords (name, is_species, type, taxon_id, source_taxon_id) "
            "SELECT ?, 1, 'taxonomy', id, inat_id FROM taxa WHERE inat_id = ?", (display, tid),
        ).lastrowid
        keyword_tagging.tag_photo(db, pid, kid)
        db.commit()
    data = payload()
    assert data["encounters"][0]["species_confirmed"] == same_taxon
    rapid = (Path(__file__).parents[1] / "static/pipeline-rapid-review/queue-filters.js").read_text(encoding="utf-8")
    function = rapid[rapid.index("function hasMixedSpecies"):rapid.index("function needsSpecies")]
    script = ("var data = " + json.dumps(data) + "; var rapid = {results:data};\n"
              "function queueIncludedPhotos() { return data.photos; }\n"
              "function photoSpeciesList(p) { return p.confirmed_species_list; }\n"
              "function speciesKey(s) { return s.toLowerCase(); }\n" + function
              + "\nprocess.stdout.write(JSON.stringify(hasMixedSpecies({})));\n")
    result = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=15)
    assert json.loads(result.stdout) == (not same_taxon)


def _confirmed_species_photo(db, tmp_path, entry, name="photo.jpg"):
    """A photo tagged with a plain common-name keyword linked to its taxon —
    the shape a real catalog carries after an accept or an XMP read.
    """
    pid, _ = _photo(db, tmp_path, name)
    keyword_id = db.keywords.add(entry["common_name"], is_species=True)
    db.commit()
    local = db.conn.execute("SELECT id FROM taxa WHERE inat_id = ?", (entry["taxon_id"],)).fetchone()["id"]
    db.conn.execute("UPDATE keywords SET taxon_id = ?, source_taxon_id = ? WHERE id = ?",
                    (local, entry["taxon_id"], keyword_id))
    keyword_tagging.tag_photo(db, pid, keyword_id)
    db.commit()
    return pid


def _review_conflict(data, expected_species):
    """Run the review page's own conflict analysis over a results payload."""
    html = _review_module("species-conflicts.js")
    start = html.index("var SPECIES_CONFLICT_THRESHOLDS")
    source = ("var pipelineResults = " + json.dumps(data) + ";\n"
              + _SPECIES_CONFLICT_SHIM
              + html[start:html.index("function buildSpeciesConflictEvidence", start)]
              + "\nprocess.stdout.write(JSON.stringify(analyzePhotoSpeciesConflict("
                "pipelineResults.photos[0], " + json.dumps(expected_species) + ")));")
    result = subprocess.run([shutil.which("node"), "-e", source],
                            capture_output=True, text=True, check=True, timeout=15)
    return json.loads(result.stdout)


def test_unstamped_catalog_does_not_flag_a_species_against_itself(db, tmp_path):
    """A predicted common name the catalog cannot pin to one taxon stays
    unresolved (``name:``) while the confirmed keyword keeps the taxon its
    accept bound. Review must not read that plumbing difference as two
    species disagreeing under one name.
    """
    from pipeline import attach_species_identities

    if not shutil.which("node"):
        pytest.skip("Node is required to execute the review comparison")
    # No stamp, and a second taxon carries the same preferred name: neither
    # the index nor the catalog itself can say which species the label means.
    db.meta.set("common_name_identity_version", "")
    db.commit()
    db.conn.execute("INSERT INTO taxa (inat_id, name, common_name, rank) VALUES (?, ?, ?, ?)",
                    (18994, "Amazona autumnalis", LILAC["common_name"], "species"))
    pid = _confirmed_species_photo(db, tmp_path, LILAC)
    resolver = SpeciesResolver(db=db)
    assert resolver.resolve(LILAC["common_name"]).key == "name:lilac-crowned parrot"
    data = {"photos": [{"id": pid, "species_top5": [
        [LILAC["common_name"], .9995, "BioCLIP-2.5"],
        [LILAC["common_name"], .8813, "iNat21 (EVA-02 Large)"],
    ]}]}
    attach_species_identities(data, resolver)
    assert data["photos"][0]["confirmed_species_identities"] == [
        {"name": LILAC["common_name"], "key": f"taxon:{LILAC['taxon_id']}"},
    ]

    evidence = _review_conflict(data, LILAC["common_name"])
    assert evidence["severity"] is None
    # The predictions support the suggestion instead of arguing against it.
    assert evidence["expectedSupport"] == pytest.approx(.9404)
    assert evidence.get("alternativeSpecies") is None


def test_same_name_fold_does_not_hide_a_different_species(db, tmp_path):
    """The fold is display-name equality only: a genuinely different name at
    the same strength must still surface as a conflict.
    """
    from pipeline import attach_species_identities

    if not shutil.which("node"):
        pytest.skip("Node is required to execute the review comparison")
    db.meta.set("common_name_identity_version", "")
    db.commit()
    pid = _confirmed_species_photo(db, tmp_path, LILAC)
    data = {"photos": [{"id": pid, "species_top5": [
        [BROWED["common_name"], .9995, "BioCLIP-2.5"],
        [BROWED["common_name"], .8813, "iNat21 (EVA-02 Large)"],
    ]}]}
    attach_species_identities(data, SpeciesResolver(db=db))

    evidence = _review_conflict(data, LILAC["common_name"])
    assert evidence["severity"] == "strong"
    assert evidence["alternativeSpecies"] == BROWED["common_name"]


def test_group_review_modal_reads_the_same_conflict_as_the_card(db, tmp_path):
    """The modal and the photo card behind it must agree. The modal has to
    resolve the review unit's own species key to do that: an encounter holding
    two identified taxa that share one display name leaves ``species_identities``
    on the ambiguous ``name:`` fallback, which the modal would otherwise read as
    agreement while the card reads a conflict.
    """
    from encounters import encounter_species_label
    from pipeline import attach_species_identities, serialize_results

    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required to execute the review comparison")
    display = "Sharedus species"
    db.conn.execute("UPDATE taxa SET name = ?, common_name = NULL WHERE inat_id IN (18976, 18997)", (display,))
    for i, tid in enumerate((18976, 18997)):
        _, det = _photo(db, tmp_path, f"modal-homonym-{i}.jpg")
        db.predictions.add(det, display, .99, "BioCLIP", labels_fingerprint="custom", taxonomy={"taxon_id": tid})
        db.commit()
    photos = load_photo_features(db)
    data = serialize_results({"photos": photos, "summary": {}, "encounters": [
        {"photos": photos, "species": encounter_species_label(photos), "bursts": [photos]},
    ]})
    data = json.loads(json.dumps(data))
    attach_species_identities(data, SpeciesResolver(db=db))
    # The shared name itself cannot identify either taxon.
    assert data["species_identities"][display]["key"].startswith("name:")

    html = _review_module("species-conflicts.js")
    helpers = html[html.index("var SPECIES_CONFLICT_THRESHOLDS"):html.index("function buildSpeciesConflictEvidence")]
    html = _review_module("metadata.js")
    modal_start = html.index("var conflictEnc = state.pipelineResults")
    modal = html[modal_start:html.index("  // Species predictions:", modal_start)]
    script = ("var pipelineResults = " + json.dumps(data) + ";\n"
              + "var grmState = {encIdx: 0, burstIdx: 0};\n"
              + "var photo = pipelineResults.photos[1];\n"
              + "function escapeHtml(s) { return String(s); }\n"
              + "function formatSpeciesConfidence(v) { return Math.round(v * 100) + '%'; }\n"
              + _SPECIES_CONFLICT_SHIM
              + helpers + "\nvar html = '';\n" + modal + "\nprocess.stdout.write(html);")
    result = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=15)
    assert "Strong classification conflict" in result.stdout


def test_partially_confirmed_encounter_keeps_a_same_name_taxon_visible(db, tmp_path):
    """A mixed encounter carries ``confirmed_species`` with ``species_confirmed``
    false, so the review unit offers no identity key and the expected side falls
    back to the ambiguous shared name. An untagged frame whose prediction names
    a *different* identified taxon is still a real conflict — the fold only
    absorbs predictions that carry no identity of their own.
    """
    from encounters import encounter_species_label
    from pipeline import attach_species_identities, serialize_results

    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required to execute the review comparison")
    display = "Sharedus species"
    db.conn.execute("UPDATE taxa SET name = ?, common_name = NULL WHERE inat_id IN (18976, 18997)", (display,))
    pids = []
    for i, tid in enumerate((18976, 18997)):
        pid, det = _photo(db, tmp_path, f"partial-{i}.jpg")
        pids.append(pid)
        db.predictions.add(det, display, .99, "BioCLIP", labels_fingerprint="custom", taxonomy={"taxon_id": tid})
        db.commit()
    # Only the first frame is tagged: the encounter is partially confirmed.
    keyword_id = db.conn.execute(
        "INSERT INTO keywords (name, is_species, type, taxon_id, source_taxon_id) "
        "SELECT ?, 1, 'taxonomy', id, inat_id FROM taxa WHERE inat_id = ?", (display, 18976),
    ).lastrowid
    keyword_tagging.tag_photo(db, pids[0], keyword_id)
    db.commit()

    photos = load_photo_features(db)
    data = serialize_results({"photos": photos, "summary": {}, "encounters": [
        {"photos": photos, "species": encounter_species_label(photos), "bursts": [photos]},
    ]})
    data = json.loads(json.dumps(data))
    attach_species_identities(data, SpeciesResolver(db=db))
    encounter = data["encounters"][0]
    assert encounter["confirmed_species"] == display
    assert encounter["species_confirmed"] is False
    assert data["species_identities"][display]["key"].startswith("name:")

    html = _review_module("species-conflicts.js")
    source = html[html.index("var SPECIES_CONFLICT_THRESHOLDS"):html.index("function formatSpeciesConfidence")]
    script = ("var pipelineResults = " + json.dumps(data) + ";\n"
              + _SPECIES_CONFLICT_SHIM + source
              + "\nvar photoMap = {}; pipelineResults.photos.forEach(function(p) { photoMap[p.id] = p; });"
                "process.stdout.write(JSON.stringify(buildSpeciesConflictEvidence(photoMap)));")
    result = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=15)
    evidence = json.loads(result.stdout)
    # The untagged frame predicts the other taxon under the same name.
    assert evidence[str(pids[1])]["severity"] == "strong"
    assert evidence[str(pids[0])]["severity"] is None


def test_review_consensus_aliases_keep_source_identity_without_taxonomy():
    resolver = SpeciesResolver()
    row = {"species": "Towhee", "source_taxon_id": 42,
           "scientific_name": "Melozone crissalis", "group_id": "burst",
           "individual": json.dumps({"Towhee (Melozone crissalis)": 2})}
    assert resolver.consensus(row).key == resolver.prediction(row).key == "taxon:42"
    # A different winning species must not inherit the minority's source ID.
    row["individual"] = json.dumps({"Sparrow": 2, "Towhee": 1})
    assert resolver.consensus(row).key == "name:sparrow"


def test_review_display_resolves_science_without_merging_other_qualifiers(db):
    resolver = SpeciesResolver(db=db)
    assert resolver.display("Parrot (Amazona finschi)").key == f"taxon:{LILAC['taxon_id']}"
    assert resolver.display("Parrot (Amazona rhodocorytha)").key == f"taxon:{BROWED['taxon_id']}"
    assert resolver.display("Parrot (juvenile)").key == "name:parrot (juvenile)"
    assert resolver.display("Parrot (unknown)").key != resolver.display("Parrot").key
    assert resolver.display("Parrot (taxon ²)").taxon_id is None


@pytest.mark.parametrize("votes", ["broken", "[]", "{}", '{"Parrot": 1, "Other": "two"}'])
def test_review_consensus_invalid_votes_preserve_prediction_identity(db, votes):
    row = {"species": "Parrot", "source_taxon_id": LILAC["taxon_id"],
           "group_id": "burst", "individual": votes}
    assert SpeciesResolver(db=db).consensus(row).key == f"taxon:{LILAC['taxon_id']}"


@pytest.mark.parametrize("row,evidence", [
    ({"classifier_model": "BioCLIP-2.5", "labels_fingerprint": "custom", "source_taxon_id": None}, False),
    ({"classifier_model": "BioCLIP-2.5", "labels_fingerprint": "legacy", "source_taxon_id": None}, False),
    ({"classifier_model": "BioCLIP-2.5", "labels_fingerprint": "custom", "source_taxon_id": 18976}, True),
    ({"classifier_model": "BioCLIP-2.5", "labels_fingerprint": "tol", "source_taxon_id": None}, True),
    ({"classifier_model": "iNat21 (EVA-02 Large)", "labels_fingerprint": "x", "source_taxon_id": None}, True),
    ({"classifier_model": "inat-lowercase", "labels_fingerprint": "x", "source_taxon_id": None}, False),
])
def test_stored_taxonomy_evidence_rule_agrees_in_python_and_sql(db, row, evidence):
    assert stored_taxonomy_is_evidence(row) is evidence
    sql = db.conn.execute(
        f"SELECT {stored_taxonomy_evidence_sql('pr')} FROM (SELECT ? AS classifier_model, "
        "? AS labels_fingerprint, ? AS source_taxon_id) pr",
        (row["classifier_model"], row["labels_fingerprint"], row["source_taxon_id"]),
    ).fetchone()[0]
    assert bool(sql) is evidence


def test_resolved_prediction_taxonomy_replaces_a_neighbours_guess(db):
    resolver = SpeciesResolver(db=db)
    guessed = {"species": "Lilac-crowned Parrot", "classifier_model": "BioCLIP-2.5",
               "labels_fingerprint": "custom", "source_taxon_id": None,
               "scientific_name": BROWED["scientific_name"], "taxonomy_genus": "Amazona",
               "taxonomy_family": "Wrongidae"}
    shown = resolved_prediction_taxonomy(guessed, resolver)
    assert shown["scientific_name"] == LILAC["scientific_name"]
    # The guess's ranks are not shown next to a binomial they do not belong to.
    assert shown["taxonomy_family"] is None and shown["taxonomy_genus"] is None
    # A guess that names the label's own taxon keeps its ranks.
    agreeing = {**guessed, "scientific_name": LILAC["scientific_name"]}
    assert resolved_prediction_taxonomy(agreeing, resolver)["taxonomy_family"] == "Wrongidae"
    # Nothing verifies the label: no binomial rather than the guessed one.
    hybrid = {**guessed, "species": "Lilac-crowned × Red-crowned Amazon"}
    assert resolved_prediction_taxonomy(hybrid, resolver) == dict.fromkeys(PREDICTION_TAXONOMY_COLUMNS)
    # A fixed-head row's stored taxonomy is the model's output and passes through.
    native = {**guessed, "classifier_model": "iNat21", "labels_fingerprint": "tol"}
    assert resolved_prediction_taxonomy(native, resolver)["scientific_name"] == BROWED["scientific_name"]


# Every SQL string that reads a prediction's stored scientific name, with why
# it is safe. A custom-label row's stored name can be another species' guess,
# so a new reader must resolve the label (``SpeciesResolver.prediction`` /
# ``resolved_prediction_taxonomy``) or gate on ``stored_taxonomy_evidence_sql``
# before it shows, searches or submits the name — then list itself here.
RAW_SCIENTIFIC_NAME_READERS = {
    "repositories/calibration.py": "gated on stored_taxonomy_evidence_sql; scored against manual tags only",
    "repositories/culling.py": "identity via SpeciesResolver.prediction in culling._load_top_predictions",
    "repositories/masks_features.py": "presence ordering and class routing only; guesses keep the right class",
    "repositories/pipeline_features.py": "pipeline.py resolves identity via SpeciesResolver.prediction",
    "repositories/predictions.py": (
        "get_top_prediction_for_photo returns provenance; web/inat.py resolves it; "
        "get_predictions_by_id's decision rows resolved via SpeciesResolver in web/predictions.py; "
        "get_inspector_predictions_for_photo's Pipeline Inspector payload via "
        "resolved_prediction_taxonomy in web/pipeline.py"
    ),
    "repositories/stats.py": "presence ordering only",
}


def test_every_raw_scientific_name_reader_is_reviewed():
    import ast
    import re

    pattern = re.compile(r"\b(pr|pred)\.scientific_name\b")
    root = Path(__file__).resolve().parents[1]
    readers = set()
    for path in root.rglob("*.py"):
        if "tests" in path.relative_to(root).parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and pattern.search(node.value):
                readers.add(path.relative_to(root).as_posix())
    assert readers == set(RAW_SCIENTIFIC_NAME_READERS)


def test_inspector_and_review_payloads_resolve_guessed_binomials(app_and_db):
    """The Pipeline Inspector and /api/predictions show the label's resolved
    binomial, never a custom-label row's guessed one, and alternatives too."""
    app, database = app_and_db
    for entry in (BROWED, LILAC):
        database.conn.execute("INSERT INTO taxa (inat_id, name, common_name, rank) VALUES (?, ?, ?, ?)",
                              (entry["taxon_id"], entry["scientific_name"], entry["common_name"], entry["rank"]))
    pid = database.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()["id"]
    det = database.detections.save(pid, [{"box": {"x": .1, "y": .1, "w": .5, "h": .5}, "confidence": .9,
                                          "category": "animal"}], detector_model="MDV6")[0]
    database.commit()
    guess = {"scientific_name": BROWED["scientific_name"], "genus": "Amazona", "family": "Wrongidae"}
    database.predictions.add(det, "Lilac-crowned Parrot", .9, "BioCLIP-2.5", labels_fingerprint="custom",
                            taxonomy=guess)
    database.predictions.add(det, "Red-browed Parrot", .1, "BioCLIP-2.5", labels_fingerprint="custom",
                            status="alternative", taxonomy={**guess, "scientific_name": LILAC["scientific_name"]})
    database.commit()
    client = app.test_client()

    inspector = {p["species"]: p for p in client.get(f"/api/photos/{pid}/pipeline").get_json()["predictions"]}
    assert inspector["Lilac-crowned Parrot"]["scientific_name"] == LILAC["scientific_name"]
    assert inspector["Lilac-crowned Parrot"]["taxonomy_family"] is None

    review = [p for p in client.get("/api/predictions").get_json()["predictions"]
              if p["species"] == "Lilac-crowned Parrot"]
    assert review and review[0]["scientific_name"] == LILAC["scientific_name"]
    assert [a["scientific_name"] for a in review[0]["alternatives"]] == [BROWED["scientific_name"]]
